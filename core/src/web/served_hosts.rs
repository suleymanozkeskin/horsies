//! The host names under which a web UI is served.
//!
//! A mount that asks nobody for a credential is open to each page that the browser of a person
//! near it shows: the name of a hostile site can lead to `127.0.0.1` after its page has loaded
//! (DNS rebinding), and the browser then counts the page and the web UI as one site. The
//! request still names the hostile host, so the handler refuses each host that it does not
//! serve.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::net::Ipv6Addr;

/// A host name or an address with no port, in lower case. An IPv6 address is in its short form
/// and has no brackets, so two texts of one address are one name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostName(String);

/// Why a list of texts names no [`ServedHosts::Only`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServedHostsRefused {
    #[error("the list of hosts is empty, so the web UI would answer nobody")]
    NoHost,
    #[error(
        "{text:?} is no host name: give the name or the address alone, such as `localhost` or \
         `ops.example.com`, with no scheme, no port and no path"
    )]
    NotAHostName { text: String },
}

impl HostName {
    /// Errors: [`ServedHostsRefused::NotAHostName`] for an empty text, and for one with a
    /// scheme, a port, a path or a wildcard.
    fn parse(text: &str) -> Result<Self, ServedHostsRefused> {
        match host_of_header(text) {
            Some(host) if !has_a_port(text) => Ok(Self(host)),
            Some(_) | None => Err(ServedHostsRefused::NotAHostName {
                text: text.to_owned(),
            }),
        }
    }
}

/// The hosts that a web handler serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServedHosts {
    /// Each host: the app decides about each request, so a foreign page has no credential.
    Every,
    /// These hosts only.
    Only(Vec<HostName>),
}

impl ServedHosts {
    /// Only the hosts that `names` names. Errors: each variant of [`ServedHostsRefused`]; the
    /// first text that is no host name is the one that the error names.
    pub fn only<Name: AsRef<str>>(names: &[Name]) -> Result<Self, ServedHostsRefused> {
        if names.is_empty() {
            return Err(ServedHostsRefused::NoHost);
        }
        let names = names.iter().map(|name| HostName::parse(name.as_ref()));
        names.collect::<Result<_, _>>().map(Self::Only)
    }

    /// Whether a request with the `Host` header `header` is served. A request that names no
    /// host, or one that does not read, is served by [`ServedHosts::Every`] only. Pure.
    pub(crate) fn serves(&self, header: Option<&str>) -> bool {
        match self {
            Self::Every => true,
            Self::Only(names) => header
                .and_then(host_of_header)
                .is_some_and(|host| names.iter().any(|name| name.0 == host)),
        }
    }
}

/// The host of a `Host` header (`name`, `name:port`, `[address]:port`), as [`HostName`] keeps
/// it. `None`: the text is no such header. Pure.
fn host_of_header(text: &str) -> Option<String> {
    if let Ok(address) = text.parse::<Ipv6Addr>() {
        return Some(address.to_string());
    }
    if let Some(rest) = text.strip_prefix('[') {
        let (address, after) = rest.split_once(']')?;
        let address: Ipv6Addr = address.parse().ok()?;
        let port = match after {
            "" => "",
            _ => after.strip_prefix(':')?,
        };
        return is_a_port(port).then(|| address.to_string());
    }
    let (host, port) = text.split_once(':').unwrap_or((text, ""));
    // `localhost.` is the same host as `localhost`.
    let host = host.strip_suffix('.').unwrap_or(host);
    let is_a_host = !host.is_empty()
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte));
    (is_a_port(port) && is_a_host).then(|| host.to_ascii_lowercase())
}

/// Whether `text`, what follows the colon of a host, is a port or nothing. Pure.
fn is_a_port(text: &str) -> bool {
    text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Whether `text`, a readable host, ends with a port or its colon. Pure.
fn has_a_port(text: &str) -> bool {
    match text.strip_prefix('[') {
        Some(rest) => !rest.ends_with(']'),
        None => text.contains(':') && text.parse::<Ipv6Addr>().is_err(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_host_name_has_no_scheme_no_port_no_path_and_no_wildcard() {
        for name in [
            "localhost",
            "ops.example.com",
            "127.0.0.1",
            "::1",
            "[::1]",
            "OPS",
        ] {
            assert!(ServedHosts::only(&[name]).is_ok(), "{name}");
        }
        for refused in [
            "",
            ".",
            "localhost:8000",
            "[::1]:8000",
            "localhost:",
            "http://localhost",
            "a/b",
            "*",
            "*.example.com",
            "a b",
            "[::1",
            "a,b",
        ] {
            let expected = ServedHostsRefused::NotAHostName {
                text: refused.to_owned(),
            };
            assert_eq!(ServedHosts::only(&["localhost", refused]), Err(expected));
        }
        let none: [&str; 0] = [];
        assert_eq!(ServedHosts::only(&none), Err(ServedHostsRefused::NoHost));
    }

    #[test]
    fn a_request_is_served_under_a_named_host_with_any_port_and_case() {
        let hosts =
            ServedHosts::only(&["localhost", "::1", "Ops.Example.com"]).expect("host names");
        for served in [
            "localhost",
            "localhost:8000",
            "LOCALHOST:1",
            "localhost.",
            "localhost.:80",
            "[::1]:8000",
            "[::1]",
            "ops.example.com",
        ] {
            assert!(hosts.serves(Some(served)), "{served}");
        }
        for foreign in [
            "rebind.attacker.example:8000",
            "localhost.attacker.example",
            "xlocalhost",
            "localhost@attacker.example",
            "localhost:80:80",
            "localhost:8000/x",
            "localhost, a",
            "",
            ":8000",
            "127.0.0.1",
            "[::1]x",
            "[localhost]",
        ] {
            assert!(!hosts.serves(Some(foreign)), "{foreign:?}");
        }
        assert!(!hosts.serves(None), "a request that names no host");
        for name in ["0:0:0:0:0:0:0:1", "[::0001]", "::1"] {
            let hosts = ServedHosts::only(&[name]).expect("an address");
            for header in ["[::1]:8000", "[0:0::1]", "[::1]"] {
                assert!(hosts.serves(Some(header)), "{name} {header}");
            }
            assert!(!hosts.serves(Some("[::2]")), "{name}");
        }
        let upper = ServedHosts::only(&["2001:DB8::A"]).expect("an address");
        assert!(upper.serves(Some("[2001:db8:0::a]")));
        assert!(ServedHosts::Every.serves(None));
        assert!(ServedHosts::Every.serves(Some("rebind.attacker.example")));
    }
}
