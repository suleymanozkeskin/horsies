//! The databases of the life on the test server: created at the start and
//! dropped at the end.

use tokio_postgres::NoTls;

/// The variable that names the URL of the test server (its admin database).
const URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL";
/// The variable that names the prefix of the databases of the life.
const PREFIX_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_PREFIX";
/// The prefix when the variable names none.
const DEFAULT_PREFIX: &str = "perennial_outside_";

/// Why a database of the life is not there.
#[derive(Debug, thiserror::Error)]
pub enum ServerFailure {
    #[error("{URL_VARIABLE} is not set: the life needs a test server")]
    UrlMissing,
    #[error("the test server URL has no database path: {0}")]
    UrlWithoutDatabase(String),
    #[error("the test server refused {step}: {error}")]
    Statement {
        step: &'static str,
        error: tokio_postgres::Error,
    },
}

/// The test server and the database names of this process.
pub struct TestServer {
    admin_url: String,
    prefix: String,
}

impl TestServer {
    /// The server of the environment.
    ///
    /// Errors: [`ServerFailure::UrlMissing`].
    pub fn from_environment() -> Result<Self, ServerFailure> {
        let admin_url = std::env::var(URL_VARIABLE).map_err(|_unset| ServerFailure::UrlMissing)?;
        let prefix =
            std::env::var(PREFIX_VARIABLE).unwrap_or_else(|_unset| DEFAULT_PREFIX.to_owned());
        Ok(Self { admin_url, prefix })
    }

    /// The name of the database `role` of this process.
    fn name(&self, role: &str) -> String {
        format!("{}{role}_{}", self.prefix, std::process::id())
    }

    /// The URL of the database `name` on the server.
    fn url_of(&self, name: &str) -> Result<String, ServerFailure> {
        let (without_query, query) = match self.admin_url.split_once('?') {
            Some((head, query)) => (head, Some(query)),
            None => (self.admin_url.as_str(), None),
        };
        let Some((base, _admin_database)) = without_query.rsplit_once('/') else {
            return Err(ServerFailure::UrlWithoutDatabase(
                "the URL has no '/'".to_owned(),
            ));
        };
        Ok(match query {
            Some(query) => format!("{base}/{name}?{query}"),
            None => format!("{base}/{name}"),
        })
    }

    /// Runs `statement` on the admin database.
    async fn admin(&self, step: &'static str, statement: &str) -> Result<(), ServerFailure> {
        let (client, connection) = tokio_postgres::connect(&self.admin_url, NoTls)
            .await
            .map_err(|error| ServerFailure::Statement { step, error })?;
        let driver = tokio::spawn(connection);
        let done = client
            .batch_execute(statement)
            .await
            .map_err(|error| ServerFailure::Statement { step, error });
        drop(client);
        let _driver_end = driver.await;
        done
    }

    /// Creates the empty database `role` of this process and gives its URL.
    ///
    /// Errors: the refusal of the server.
    pub async fn create(&self, role: &str) -> Result<String, ServerFailure> {
        let name = self.name(role);
        self.admin("the drop of a leftover database", &drop_statement(&name))
            .await?;
        self.admin(
            "the create of a database",
            &format!("CREATE DATABASE \"{name}\""),
        )
        .await?;
        self.url_of(&name)
    }

    /// Drops the database `role` of this process.
    ///
    /// Errors: the refusal of the server.
    pub async fn drop(&self, role: &str) -> Result<(), ServerFailure> {
        self.admin("the drop of a database", &drop_statement(&self.name(role)))
            .await
    }
}

/// The statement that drops the database `name`, also with sessions open.
fn drop_statement(name: &str) -> String {
    format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)")
}
