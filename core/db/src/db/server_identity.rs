//! Whether the connections of a URL prove that the server is the one that the URL names.
//!
//! Two settings prove it. `sslmode=verify-full` checks the certificate and the host name.
//! `channel_binding=require` accepts only a SCRAM login that is bound to the certificate of
//! the connection, and the driver checks the signature of the server in it. Without both, a
//! machine in the network path can take the place of the server, and read the password and
//! the data. A local server has no such path: a Unix socket, `localhost`, or a loopback
//! address.

use std::net::IpAddr;

use super::tls::{AttemptOrder, TlsMode};
use super::url::{ChannelBindingPolicy, ConnectionSettings, HostAddress};

/// What the connections of a URL prove about their server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerIdentity {
    /// Every host of the URL is this machine.
    LocalServer,
    /// `verify-full`: the certificate and the host name are checked.
    Verified,
    /// `channel_binding=require`: a server that does not hold the stored keys of the user
    /// cannot end the login, and nothing is sent before its end.
    ProvedByTheLogin,
    /// A host is not local, and no setting proves the server.
    NotVerified(UnverifiedSslMode),
}

/// An `sslmode` below `verify-full`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnverifiedSslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
}

impl UnverifiedSslMode {
    /// The libpq spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Allow => "allow",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
        }
    }
}

impl ServerIdentity {
    /// What the connections of `settings` prove. Pure: it reads no file and connects to
    /// nothing.
    pub fn of(settings: &ConnectionSettings) -> Self {
        let every_host_is_local = settings
            .endpoints()
            .iter()
            .all(|endpoint| is_local(&endpoint.host));
        if every_host_is_local {
            return Self::LocalServer;
        }
        match (settings.tls().mode(), settings.channel_binding()) {
            (TlsMode::VerifyChainAndHostName { .. }, _) => Self::Verified,
            (_, ChannelBindingPolicy::Require) => Self::ProvedByTheLogin,
            (mode, ChannelBindingPolicy::Disable | ChannelBindingPolicy::Prefer) => {
                Self::of_weaker(mode)
            }
        }
    }

    fn of_weaker(mode: &TlsMode) -> Self {
        match mode {
            TlsMode::VerifyChainAndHostName { .. } => Self::Verified,
            TlsMode::VerifyChain { .. } => Self::NotVerified(UnverifiedSslMode::VerifyCa),
            TlsMode::Weak { order, .. } => Self::NotVerified(match order {
                AttemptOrder::PlainThenTls => UnverifiedSslMode::Allow,
                AttemptOrder::TlsThenPlain => UnverifiedSslMode::Prefer,
                AttemptOrder::TlsOnly => UnverifiedSslMode::Require,
            }),
            TlsMode::Disabled => Self::NotVerified(UnverifiedSslMode::Disable),
        }
    }
}

/// Whether `host` is this machine by its text. A name that only resolves to a loopback
/// address is not local: another answer of the name service would change it. Pure.
fn is_local(host: &HostAddress) -> bool {
    match host {
        HostAddress::UnixSocketDirectory(_) => true,
        HostAddress::Tcp(name) => match name.parse::<IpAddr>() {
            Ok(address) => address.to_canonical().is_loopback(),
            Err(_not_an_address) => name.eq_ignore_ascii_case("localhost"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{parse_connection_url, ConnectionEnvironment};

    fn identity(url: &str) -> ServerIdentity {
        let settings =
            parse_connection_url(url, &ConnectionEnvironment::isolated()).expect("a valid URL");
        ServerIdentity::of(&settings)
    }

    #[test]
    fn a_local_server_needs_no_check_whatever_the_sslmode() {
        for host in [
            "localhost",
            "LOCALHOST",
            "127.0.0.1",
            "127.8.0.1",
            "[::1]",
            "[::ffff:127.0.0.1]",
            "%2Fvar%2Frun%2Fpostgresql",
            "localhost,127.0.0.1",
        ] {
            for sslmode in ["", "?sslmode=disable", "?sslmode=require"] {
                let url = format!("postgresql://u@{host}/d{sslmode}");
                assert_eq!(identity(&url), ServerIdentity::LocalServer, "{url}");
            }
        }
    }

    #[test]
    fn a_remote_server_is_not_verified_below_verify_full() {
        for (parameter, mode) in [
            ("", UnverifiedSslMode::Prefer),
            ("?sslmode=disable", UnverifiedSslMode::Disable),
            ("?sslmode=allow", UnverifiedSslMode::Allow),
            ("?sslmode=prefer", UnverifiedSslMode::Prefer),
            ("?sslmode=require", UnverifiedSslMode::Require),
            ("?sslmode=verify-ca", UnverifiedSslMode::VerifyCa),
        ] {
            let url = format!("postgresql://u@db.example.com/d{parameter}");
            assert_eq!(identity(&url), ServerIdentity::NotVerified(mode), "{url}");
            assert!(parameter.is_empty() || parameter.ends_with(mode.as_str()));
        }
        for host in [
            "10.0.0.7",
            "0.0.0.0",
            "localhost.example.com",
            "localhost,db.example.com",
        ] {
            let url = format!("postgresql://u@{host}/d");
            assert_eq!(
                identity(&url),
                ServerIdentity::NotVerified(UnverifiedSslMode::Prefer),
                "{url}"
            );
        }
    }

    #[test]
    fn a_login_that_is_bound_to_the_certificate_proves_a_remote_server() {
        for parameter in ["", "&sslmode=require", "&sslmode=verify-ca"] {
            let url =
                format!("postgresql://u@db.example.com/d?channel_binding=require{parameter}");
            assert_eq!(identity(&url), ServerIdentity::ProvedByTheLogin, "{url}");
        }
        for policy in ["prefer", "disable"] {
            let url = format!("postgresql://u@db.example.com/d?channel_binding={policy}");
            assert_eq!(
                identity(&url),
                ServerIdentity::NotVerified(UnverifiedSslMode::Prefer),
                "{url}"
            );
        }
    }

    #[test]
    fn verify_full_and_the_system_roots_verify_a_remote_server() {
        for parameter in [
            "sslmode=verify-full",
            "sslrootcert=system",
            "sslmode=verify-full&sslrootcert=system",
        ] {
            let url = format!("postgresql://u@db.example.com/d?{parameter}");
            assert_eq!(identity(&url), ServerIdentity::Verified, "{url}");
        }
    }
}
