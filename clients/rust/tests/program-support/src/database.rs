//! A scratch database of one test, dropped with its value.
//!
//! The test server is named by `PERENNIAL_TEST_DATABASE_URL`. The names of the databases start with
//! `PERENNIAL_TEST_DATABASE_PREFIX`, or with [`DEFAULT_PREFIX`] when it is not set.

use std::sync::atomic::{AtomicU32, Ordering};

use tokio_postgres::NoTls;
use url::Url;

use crate::error::SupportError;

pub const SERVER_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL";
pub const PREFIX_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_PREFIX";
pub const DEFAULT_PREFIX: &str = "perennial_programs_";
/// The longest prefix: the name is `<prefix><label>_<process id>_<count>`, and PostgreSQL cuts names at 63 bytes.
const PREFIX_BYTES_MAXIMUM: usize = 24;
/// The longest label of a database name.
const LABEL_BYTES_MAXIMUM: usize = 20;
/// The database that the create and the drop connect to.
const MAINTENANCE_DATABASE: &str = "postgres";

/// The `idle_in_transaction_session_timeout` of every scratch database: 2 s.
///
/// The source is the smallest scenario wake-up time limit, 3 s in
/// `clients/rust/tests/e2e/src/programs/long_inline.rs` (`WAKE_UP_TIME_LIMIT`, the catalog's 3 s);
/// `check_live` requires this timeout strictly below that limit
/// (`IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). The test server setting stays untouched:
/// each created database gets the value with `ALTER DATABASE ... SET`.
pub const IDLE_IN_TRANSACTION_SESSION_TIMEOUT: &str = "2s";

static DATABASE_COUNT: AtomicU32 = AtomicU32::new(0);

/// An empty database on the test server. Dropping the value drops the database, with its open sessions.
#[derive(Debug)]
pub struct ScratchDatabase {
    name: String,
    url: String,
    server_url: String,
}

fn server_url() -> Result<String, SupportError> {
    match std::env::var(SERVER_URL_VARIABLE) {
        Ok(url) if !url.is_empty() => Ok(url),
        Ok(_) | Err(_) => Err(SupportError::ServerUrlMissing),
    }
}

fn prefix() -> Result<String, SupportError> {
    let prefix = match std::env::var(PREFIX_VARIABLE) {
        Ok(prefix) if !prefix.is_empty() => prefix,
        Ok(_) | Err(_) => return Ok(DEFAULT_PREFIX.to_owned()),
    };
    let lowercase = prefix
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
    if lowercase && prefix.len() <= PREFIX_BYTES_MAXIMUM && prefix.ends_with('_') {
        Ok(prefix)
    } else {
        Err(SupportError::PrefixInvalid { prefix })
    }
}

fn url_with_database(server_url: &str, database: &str) -> Result<String, SupportError> {
    let mut parsed = Url::parse(server_url).map_err(|cause| SupportError::ServerUrlInvalid {
        cause: cause.to_string(),
    })?;
    parsed.set_path(database);
    Ok(parsed.to_string())
}

/// `url` with the query parameter `name=value` after the parameters that it has. The URL is read and written by
/// `Url`, so a query that is already present stays.
///
/// Errors: `SupportError::ServerUrlInvalid` when `url` does not parse. Pure.
pub fn url_with_query_parameter(
    url: &str,
    name: &str,
    value: &str,
) -> Result<String, SupportError> {
    let mut parsed = Url::parse(url).map_err(|cause| SupportError::ServerUrlInvalid {
        cause: cause.to_string(),
    })?;
    parsed.query_pairs_mut().append_pair(name, value);
    Ok(parsed.to_string())
}

fn server_error(subject: &str, cause: impl std::fmt::Display) -> SupportError {
    SupportError::Server {
        subject: subject.to_owned(),
        cause: cause.to_string(),
    }
}

async fn run_on_server(server_url: &str, statement: &str) -> Result<(), SupportError> {
    let maintenance_url = url_with_database(server_url, MAINTENANCE_DATABASE)?;
    let (client, connection) = tokio_postgres::connect(&maintenance_url, NoTls)
        .await
        .map_err(|cause| server_error("connect to the test server", cause))?;
    let driver = tokio::spawn(connection);
    let result = client
        .batch_execute(statement)
        .await
        .map_err(|cause| server_error(statement, cause));
    drop(client);
    // The driver ends when the client drops; its own error does not change the answer of the statement.
    let _ended = driver.await;
    result
}

impl ScratchDatabase {
    /// Creates an empty database. `label`: lowercase letters, digits and `_`, at most 20 bytes.
    pub async fn create(label: &str) -> Result<ScratchDatabase, SupportError> {
        let valid = !label.is_empty()
            && label.len() <= LABEL_BYTES_MAXIMUM
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
        if !valid {
            return Err(SupportError::Server {
                subject: "scratch database label".to_owned(),
                cause: format!(
                    "{label:?} is not 1 to {LABEL_BYTES_MAXIMUM} lowercase letters, digits or `_`"
                ),
            });
        }
        let server_url = server_url()?;
        let count = DATABASE_COUNT.fetch_add(1, Ordering::SeqCst);
        let name = format!("{}{label}_{}_{count}", prefix()?, std::process::id());
        let url = url_with_database(&server_url, &name)?;
        run_on_server(&server_url, &format!("CREATE DATABASE {name}")).await?;
        let setting = format!(
            "ALTER DATABASE {name} SET idle_in_transaction_session_timeout = '{IDLE_IN_TRANSACTION_SESSION_TIMEOUT}'"
        );
        if let Err(error) = run_on_server(&server_url, &setting).await {
            let _dropped = run_on_server(
                &server_url,
                &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
            )
            .await;
            return Err(error);
        }
        Ok(ScratchDatabase {
            name,
            url,
            server_url,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The URL of the database, with the credentials of the server URL.
    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for ScratchDatabase {
    /// Drops the database on a thread of its own, so it works inside and outside a runtime. A failed drop is written
    /// to the standard error: a panic here would hide the failure of the test that is already failing.
    fn drop(&mut self) {
        let server_url = self.server_url.clone();
        let name = self.name.clone();
        let dropped = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            match runtime {
                Ok(runtime) => runtime.block_on(run_on_server(
                    &server_url,
                    &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
                )),
                Err(cause) => Err(server_error("runtime of the database drop", cause)),
            }
        })
        .join();
        match dropped {
            Ok(Ok(())) => {}
            Ok(Err(error)) => eprintln!("scratch database {} was not dropped: {error}", self.name),
            Err(_) => eprintln!(
                "scratch database {} was not dropped: the drop thread panicked",
                self.name
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_parameter_is_added_to_a_url_without_a_query() {
        let url = url_with_query_parameter(
            "postgresql://postgres@127.0.0.1:55433/app",
            "keepalives",
            "1",
        )
        .expect("the URL parses");
        assert_eq!(
            url,
            "postgresql://postgres@127.0.0.1:55433/app?keepalives=1"
        );
    }

    #[test]
    fn a_parameter_is_added_after_the_query_that_the_url_has() {
        let url = url_with_query_parameter(
            "postgresql://postgres@127.0.0.1:55433/app?sslmode=disable",
            "keepalives",
            "1",
        )
        .expect("the URL parses");
        assert_eq!(
            url,
            "postgresql://postgres@127.0.0.1:55433/app?sslmode=disable&keepalives=1"
        );
    }

    #[test]
    fn a_url_that_does_not_parse_is_refused_with_the_cause() {
        let refused = url_with_query_parameter("not a url", "keepalives", "1");
        assert!(
            matches!(refused, Err(SupportError::ServerUrlInvalid { .. })),
            "{refused:?}"
        );
    }
}
