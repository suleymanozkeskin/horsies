//! The database URL of the Acme demo.
//!
//! `ACME_DATABASE_URL` in the environment names the database. It has no
//! default: a missing or a blank value stops the program at its start.

use std::env;

use thiserror::Error;
use url::Url;

pub const ACME_URL_VARIABLE: &str = "ACME_DATABASE_URL";
pub const ACME_DATABASE_NAME: &str = "acme_demo";
pub const MAINTENANCE_DATABASE_NAME: &str = "postgres";
/// The URL form of SQLAlchemy with psycopg. The showcase accepts it, so that
/// one URL can serve a Python program too.
pub const SQLALCHEMY_SCHEME: &str = "postgresql+psycopg";
/// Native libpq and SQLx URL forms accepted by the Rust showcase.
pub const POSTGRESQL_SCHEME: &str = "postgresql";
pub const POSTGRES_SCHEME: &str = "postgres";
/// Canonical scheme used for SQLx connections after normalization.
pub const PSYCOPG_SCHEME: &str = "postgresql";

/// Why `ACME_DATABASE_URL` names no database. No message holds the URL: it can
/// have a password.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum SettingsError {
    #[error(
        "{ACME_URL_VARIABLE} is not set: set it to the URL of the showcase database, \
         postgresql://USER:PASSWORD@HOST:5432/{ACME_DATABASE_NAME}"
    )]
    NotSet,
    #[error("{ACME_URL_VARIABLE} is blank")]
    Blank,
    #[error("{ACME_URL_VARIABLE} is not valid UTF-8")]
    NotUtf8,
    #[error("{ACME_URL_VARIABLE} is not a valid URL: {0}")]
    NotAUrl(url::ParseError),
    #[error(
        "{ACME_URL_VARIABLE} has the scheme {scheme:?}; it must be {POSTGRESQL_SCHEME}, \
         {POSTGRES_SCHEME} or {SQLALCHEMY_SCHEME}"
    )]
    SchemeNotAccepted { scheme: String },
    #[error("{ACME_URL_VARIABLE} has no database name; append /{ACME_DATABASE_NAME}")]
    NoDatabaseName,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseSettings {
    /// The URL as the variable gives it.
    pub url: String,
    /// The same target in a libpq/SQLx-compatible form.
    pub psycopg_dsn: String,
    /// The server's maintenance database on the same host and credentials.
    pub maintenance_dsn: String,
    pub database_name: String,
}

impl DatabaseSettings {
    pub fn sqlx_url(&self) -> &str {
        &self.psycopg_dsn
    }
}

/// The settings of the database that `ACME_DATABASE_URL` names.
pub fn resolve_database_settings() -> Result<DatabaseSettings, SettingsError> {
    match env::var(ACME_URL_VARIABLE) {
        Ok(url) => database_settings_of(&url),
        Err(env::VarError::NotPresent) => Err(SettingsError::NotSet),
        Err(env::VarError::NotUnicode(_)) => Err(SettingsError::NotUtf8),
    }
}

/// The settings of the database at `url`. Pure.
pub fn database_settings_of(url: &str) -> Result<DatabaseSettings, SettingsError> {
    let url = url.trim();
    if url.is_empty() {
        return Err(SettingsError::Blank);
    }
    let parsed = Url::parse(url).map_err(SettingsError::NotAUrl)?;
    let scheme = parsed.scheme();
    if !matches!(
        scheme,
        SQLALCHEMY_SCHEME | POSTGRESQL_SCHEME | POSTGRES_SCHEME
    ) {
        return Err(SettingsError::SchemeNotAccepted {
            scheme: scheme.to_owned(),
        });
    }
    let database_name = parsed.path().trim_start_matches('/').to_owned();
    if database_name.is_empty() {
        return Err(SettingsError::NoDatabaseName);
    }
    let rest = &url[scheme.len()..];
    let mut native =
        Url::parse(&format!("{PSYCOPG_SCHEME}{rest}")).map_err(SettingsError::NotAUrl)?;
    let psycopg_dsn = native.to_string();
    native.set_path(&format!("/{MAINTENANCE_DATABASE_NAME}"));
    Ok(DatabaseSettings {
        url: url.to_owned(),
        psycopg_dsn,
        maintenance_dsn: native.to_string(),
        database_name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_accepted_scheme_gives_the_native_url_and_the_maintenance_database() {
        for scheme in [POSTGRESQL_SCHEME, POSTGRES_SCHEME, SQLALCHEMY_SCHEME] {
            let url = format!("{scheme}://user:p%40ss@example:5432/shop?sslmode=require");
            let settings = database_settings_of(&url).expect("an accepted URL");
            assert_eq!(settings.url, url);
            assert_eq!(settings.database_name, "shop");
            assert_eq!(
                settings.psycopg_dsn,
                "postgresql://user:p%40ss@example:5432/shop?sslmode=require"
            );
            assert_eq!(
                settings.maintenance_dsn,
                "postgresql://user:p%40ss@example:5432/postgres?sslmode=require"
            );
        }
    }

    #[test]
    fn a_url_that_names_no_usable_database_is_refused_with_its_cause() {
        assert_eq!(database_settings_of("  "), Err(SettingsError::Blank));
        assert!(matches!(
            database_settings_of("acme_demo"),
            Err(SettingsError::NotAUrl(_))
        ));
        assert_eq!(
            database_settings_of("mysql://localhost/acme_demo"),
            Err(SettingsError::SchemeNotAccepted {
                scheme: "mysql".to_owned()
            })
        );
        assert_eq!(
            database_settings_of("postgresql://localhost"),
            Err(SettingsError::NoDatabaseName)
        );
    }

    #[test]
    fn the_message_of_a_missing_variable_names_it() {
        assert!(SettingsError::NotSet
            .to_string()
            .contains(ACME_URL_VARIABLE));
    }
}
