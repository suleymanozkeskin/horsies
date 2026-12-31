//! The style sheet of the app that the page adds after its own, judged as a browser reads it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The URL of a style sheet that the content policy of the page can allow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StyleSheetUrl {
    text: String,
    site: StyleSheetSite,
}

/// The site that serves a style sheet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StyleSheetSite {
    /// The site of the page.
    Own,
    /// The origin as a content policy names it: `https://cdn.example`, or `cdn.example` for a URL
    /// with no scheme.
    Other(String),
}

/// Why a text is no [`StyleSheetUrl`]. The browser would load it and the policy would block it, or
/// the two would read another address in it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StyleSheetUrlRefused {
    #[error(
        "the style sheet URL {text:?} is empty, begins or ends with a space, or has a control \
         character or a `\\`"
    )]
    NotReadAsWritten { text: String },
    #[error(
        "the style sheet URL {text:?} is neither a path of the own site nor an `http://` or \
         `https://` URL"
    )]
    OtherScheme { text: String },
    #[error(
        "the style sheet URL {text:?} names a site that a content policy cannot name: give a host \
         of letters, digits, `.` and `-`, with a port or none, and no user name and no IPv6 address"
    )]
    SiteCannotBeNamed { text: String },
}

impl StyleSheetUrl {
    /// Errors: each variant of [`StyleSheetUrlRefused`].
    pub fn parse(text: &str) -> Result<Self, StyleSheetUrlRefused> {
        let refused_character = |c: char| c.is_control() || c == '\\';
        if text.is_empty() || text.trim() != text || text.contains(refused_character) {
            return Err(StyleSheetUrlRefused::NotReadAsWritten {
                text: text.to_owned(),
            });
        }
        let site = site_of(text)?;
        Ok(Self {
            text: text.to_owned(),
            site,
        })
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.text
    }

    pub(crate) fn site(&self) -> &StyleSheetSite {
        &self.site
    }
}

/// The site of `text`, which has no character that a browser changes. Pure.
fn site_of(text: &str) -> Result<StyleSheetSite, StyleSheetUrlRefused> {
    let (scheme, rest) = match text.strip_prefix("//") {
        Some(rest) => ("", rest),
        None => {
            let first_part = text.split(['/', '?', '#']).next().unwrap_or(text);
            if !first_part.contains(':') {
                return Ok(StyleSheetSite::Own);
            }
            let named = ["http://", "https://"].into_iter().find_map(|known| {
                let (start, rest) = text.split_at_checked(known.len())?;
                start.eq_ignore_ascii_case(known).then_some((known, rest))
            });
            named.ok_or_else(|| StyleSheetUrlRefused::OtherScheme {
                text: text.to_owned(),
            })?
        }
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    let (host, port_can_be_named) = match authority.split_once(':') {
        Some((host, port)) => (host, port.parse::<u16>().is_ok()),
        None => (authority, true),
    };
    let host_can_be_named = !host.is_empty()
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b".-".contains(&byte));
    match host_can_be_named && port_can_be_named {
        true => Ok(StyleSheetSite::Other(format!("{scheme}{authority}"))),
        false => Err(StyleSheetUrlRefused::SiteCannotBeNamed {
            text: text.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_is_of_the_own_site_or_of_a_site_that_a_policy_can_name() {
        for own in ["/theme.css", "theme.css", "./a:b.css", "?x=a:b", "/a b.css"] {
            let site = StyleSheetUrl::parse(own).map(|url| url.site);
            assert_eq!(site, Ok(StyleSheetSite::Own), "{own}");
        }
        for (url, site) in [
            ("https://cdn.example/x.css?v=1", "https://cdn.example"),
            ("HTTP://cdn.example:8080", "http://cdn.example:8080"),
            ("//cdn.example/x.css", "cdn.example"),
        ] {
            let found = StyleSheetUrl::parse(url).map(|url| url.site);
            assert_eq!(found, Ok(StyleSheetSite::Other(site.to_owned())), "{url}");
        }
    }

    #[test]
    fn a_url_that_a_browser_reads_in_another_way_is_refused() {
        for text in [
            "",
            " /x.css",
            "/x.css ",
            "http:\\\\cdn.example/x.css",
            "/\\cdn.example/x.css",
            "https://cdn.example\r\nSet-Cookie: x",
            "ht\ttps://cdn.example/x.css",
        ] {
            let text = text.to_owned();
            let refused = StyleSheetUrl::parse(&text);
            assert_eq!(
                refused,
                Err(StyleSheetUrlRefused::NotReadAsWritten { text })
            );
        }
        for text in [
            "javascript:x",
            "data:text/css,a{}",
            "ftp://a/x.css",
            "https:x.css",
            "a:b",
        ] {
            let text = text.to_owned();
            let refused = StyleSheetUrl::parse(&text);
            assert_eq!(refused, Err(StyleSheetUrlRefused::OtherScheme { text }));
        }
    }

    #[test]
    fn a_site_that_a_policy_cannot_name_is_refused() {
        for text in [
            "http://[::1]:9/x.css",
            "http://user@cdn.example/x.css",
            "https://a;script-src */x.css",
            "https://a 'unsafe-inline'/x.css",
            "https://*/x.css",
            "https:///x.css",
            "///cdn.example/x.css",
            "https://cdn.example:/x.css",
            "https://cdn.example:99999/x.css",
        ] {
            let text = text.to_owned();
            let refused = StyleSheetUrl::parse(&text);
            assert_eq!(
                refused,
                Err(StyleSheetUrlRefused::SiteCannotBeNamed { text })
            );
        }
    }
}
