//! The check problem of a remote database server that no connection verifies: the live
//! check gives it, and the start of a worker logs it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_db::db::{
    parse_connection_url, ConnectionEnvironment, ServerIdentity, UnverifiedSslMode,
};
use perennial_core_model::check_words::problem::{CheckProblem, CheckSeverity, ProblemLocation};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_model::core::config::app_databases::{AppDatabaseName, AppDatabases};
use perennial_core_model::core::config::broker::{PostgresConfig, SessionDatabase};

/// The setting whose URL names a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UrlOfTheApp {
    /// The URL of the Perennial database.
    Database,
    /// The session URL of the Perennial database.
    Session,
    /// The URL of a separate app database.
    AppDatabase(AppDatabaseName),
}

/// A remote server that the connections of a URL do not verify.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnverifiedServer {
    pub url: UrlOfTheApp,
    pub sslmode: UnverifiedSslMode,
}

/// The remote servers of an app that its connections do not verify, in the order: the
/// database, its session URL, the separate app databases. A URL that does not parse is left
/// out: its connection is refused, and nothing is sent. Pure.
pub fn unverified_servers(
    database: &PostgresConfig,
    app_databases: &AppDatabases,
) -> Vec<UnverifiedServer> {
    let session = match &database.session_database {
        SessionDatabase::SameAsDatabaseUrl => None,
        SessionDatabase::Separate { url } => Some((UrlOfTheApp::Session, url.as_str())),
    };
    let separate = app_databases.separate_entries().map(|(name, declared)| {
        (
            UrlOfTheApp::AppDatabase(name.clone()),
            declared.database_url(),
        )
    });
    std::iter::once((UrlOfTheApp::Database, database.database_url.as_str()))
        .chain(session)
        .chain(separate)
        .filter_map(|(url, text)| {
            // A libpq variable that would set the sslmode refuses the connection.
            let settings = parse_connection_url(text, &ConnectionEnvironment::isolated()).ok()?;
            match ServerIdentity::of(&settings) {
                ServerIdentity::NotVerified(sslmode) => Some(UnverifiedServer { url, sslmode }),
                ServerIdentity::LocalServer
                | ServerIdentity::Verified
                | ServerIdentity::ProvedByTheLogin => None,
            }
        })
        .collect()
}

/// The check problem of `server`, at `location`. Its text names the setting and not the
/// host: a password with an unencoded mark can stand in the host of a URL. Pure.
pub fn server_identity_problem(
    server: &UnverifiedServer,
    location: ProblemLocation,
) -> CheckProblem {
    let subject = match &server.url {
        UrlOfTheApp::Database => "database URL".to_owned(),
        UrlOfTheApp::Session => "session URL".to_owned(),
        UrlOfTheApp::AppDatabase(name) => format!("app database {name}"),
    };
    let effect = match server.sslmode {
        UnverifiedSslMode::Disable => "sends the password and the data without TLS",
        UnverifiedSslMode::Allow | UnverifiedSslMode::Prefer => {
            "can go on without TLS, and then nothing shows which server answers"
        }
        UnverifiedSslMode::Require => {
            "does not check the host name of the server, and checks its certificate only when a \
             root certificate file exists"
        }
        UnverifiedSslMode::VerifyCa => {
            "checks who signed the certificate of the server, and not its host name"
        }
    };
    CheckProblem::new(
        CheckProblemCode::DatabaseServerIdentityNotVerified,
        CheckSeverity::Finding,
        &subject,
        &format!(
            "the server is not local, and a connection with sslmode={} {effect}: a machine in \
             the network path can take the place of the server",
            server.sslmode.as_str()
        ),
        location,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::check_words::problem::NoSourceCause;
    use perennial_core_model::check_words::report::format_warning_line;

    fn config(url: &str) -> PostgresConfig {
        PostgresConfig::from_database_url(url)
    }

    #[test]
    fn a_remote_url_and_a_remote_session_url_are_judged_each_for_itself() {
        let mut database = config("postgresql://u@localhost/d");
        assert_eq!(unverified_servers(&database, &AppDatabases::none()), []);
        database.session_database = SessionDatabase::Separate {
            url: "postgresql://u@db.example.com/d?sslmode=require".to_owned(),
        };
        assert_eq!(
            unverified_servers(&database, &AppDatabases::none()),
            [UnverifiedServer {
                url: UrlOfTheApp::Session,
                sslmode: UnverifiedSslMode::Require
            }]
        );
        let proved = config("postgresql://u@db.example.com/d?channel_binding=require");
        assert_eq!(unverified_servers(&proved, &AppDatabases::none()), []);
        let verified = config("postgresql://u@db.example.com/d?sslmode=verify-full");
        assert_eq!(unverified_servers(&verified, &AppDatabases::none()), []);
    }

    #[test]
    fn the_problem_names_the_setting_and_the_sslmode_and_never_the_host() {
        let found = unverified_servers(
            &config("postgresql://u:pa@ss@db.example.com/d"),
            &AppDatabases::none(),
        );
        let [server] = found.as_slice() else {
            panic!("one server, not {found:?}");
        };
        let line = format_warning_line(&server_identity_problem(
            server,
            ProblemLocation::no_source(NoSourceCause::NotCaptured),
        ));
        assert!(
            line.starts_with(
                "[FINDING] DATABASE_SERVER_IDENTITY_NOT_VERIFIED (database URL): the server is \
                 not local, and a connection with sslmode=prefer can go on without TLS"
            ),
            "{line}"
        );
        assert!(line.contains("sslmode=verify-full"), "{line}");
        assert!(
            !line.contains("ss@db") && !line.contains("example"),
            "{line}"
        );
    }
}
