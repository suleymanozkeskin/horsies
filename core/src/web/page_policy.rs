//! The headers that every answer of the web handler carries: what a browser may load and
//! run for the page, that no page of another origin shows it in a frame, and that no cache keeps the
//! facts of a run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use http::header::{
    CACHE_CONTROL, CONTENT_SECURITY_POLICY, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS,
    X_FRAME_OPTIONS,
};
use http::{HeaderName, HeaderValue, Uri};

/// The cache rule of a built file of the page. Its name has the hash of its content, so a new
/// content has a new name: a browser may keep the file for a year, the longest time that RFC
/// 9111 names.
pub(crate) const BUILT_FILE_CACHE: &str = "private, max-age=31536000, immutable";

/// The headers of the answers of one handler, made once for all requests.
#[derive(Debug, Clone)]
pub(crate) struct AnswerHeaders {
    content_policy: HeaderValue,
}

impl AnswerHeaders {
    /// The headers for a page that also loads the style sheet at `style_sheet_url`. A URL of
    /// another site adds the origin of that site for styles, and for the fonts and the
    /// pictures that they name. Pure.
    pub(crate) fn new(style_sheet_url: Option<&str>) -> Self {
        let other = style_sheet_url
            .and_then(origin_of)
            .map_or_else(String::new, |origin| format!(" {origin}"));
        let policy = format!(
            "default-src 'self'; script-src 'self'; style-src 'self'{other}; \
             font-src 'self'{other}; img-src 'self' data:{other}; object-src 'none'; \
             base-uri 'self'; form-action 'self'; frame-ancestors 'self'"
        );
        // An origin holds letters, digits, `.`, `-`, `:`, `/`, `[` and `]` only.
        let content_policy = HeaderValue::from_str(&policy)
            .unwrap_or_else(|refused| unreachable!("the policy {policy:?} is a header: {refused}"));
        Self { content_policy }
    }

    /// Adds the headers to `headers`, the ones of an answer. An answer that names no cache rule
    /// of its own can hold facts of a run, so no cache keeps it.
    pub(crate) fn add_to(&self, headers: &mut Vec<(HeaderName, HeaderValue)>) {
        headers.extend([
            (CONTENT_SECURITY_POLICY, self.content_policy.clone()),
            (X_FRAME_OPTIONS, HeaderValue::from_static("SAMEORIGIN")),
            (X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff")),
            (REFERRER_POLICY, HeaderValue::from_static("same-origin")),
        ]);
        if headers.iter().all(|(name, _value)| name != CACHE_CONTROL) {
            headers.push((CACHE_CONTROL, HeaderValue::from_static("no-store")));
        }
    }
}

/// The origin of `url` as a content policy names it: `https://cdn.example`, or `cdn.example`
/// for a URL with no scheme (`//cdn.example/x.css`). `None`: a URL of the own site, or a text
/// with a host that a policy cannot name. Pure.
fn origin_of(url: &str) -> Option<String> {
    let (scheme, rest) = match url.strip_prefix("//") {
        Some(rest) => (String::new(), rest),
        None => {
            let (scheme, rest) = url.split_once("://")?;
            let named = ["http", "https"]
                .into_iter()
                .find(|known| scheme.eq_ignore_ascii_case(known))?;
            (format!("{named}://"), rest)
        }
    };
    let host = rest.split(['/', '?', '#']).next()?;
    let can_be_named = !host.is_empty()
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b".-:[]".contains(&byte));
    let is_an_authority = format!("http://{host}/").parse::<Uri>().is_ok();
    (can_be_named && is_an_authority).then(|| format!("{scheme}{host}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy_with(style_sheet_url: Option<&str>) -> String {
        let headers = AnswerHeaders::new(style_sheet_url);
        let policy = headers.content_policy.to_str().expect("ASCII");
        policy.to_owned()
    }

    #[test]
    fn a_style_sheet_of_another_site_adds_its_origin_and_no_other_text() {
        let own = policy_with(None);
        for of_the_own_site in ["/theme.css", "theme.css", "./a:b.css", "https://"] {
            assert_eq!(policy_with(Some(of_the_own_site)), own, "{of_the_own_site}");
        }
        for (url, origin) in [
            ("https://cdn.example/x.css?v=1", "https://cdn.example"),
            ("HTTP://cdn.example:8080", "http://cdn.example:8080"),
            ("//cdn.example/x.css", "cdn.example"),
            ("https://[::1]:9/x.css", "https://[::1]:9"),
        ] {
            let expected = format!("style-src 'self' {origin}; font-src 'self' {origin};");
            assert!(policy_with(Some(url)).contains(&expected), "{url}");
        }
        for hostile in [
            "https://a;script-src */x.css",
            "https://a 'unsafe-inline'/x.css",
            "https://user@cdn.example/x.css",
            "javascript://cdn.example/x",
            "https://a\r\nSet-Cookie: x/x.css",
        ] {
            assert_eq!(policy_with(Some(hostile)), own, "{hostile:?}");
        }
    }

    #[test]
    fn a_cache_keeps_no_answer_that_names_no_rule_of_its_own() {
        let headers = AnswerHeaders::new(None);
        for (own_rule, expected) in [
            (None, "no-store"),
            (
                Some(HeaderValue::from_static(BUILT_FILE_CACHE)),
                "private, max-age=31536000, immutable",
            ),
        ] {
            let mut found: Vec<_> = own_rule
                .map(|rule| (CACHE_CONTROL, rule))
                .into_iter()
                .collect();
            headers.add_to(&mut found);
            let rules = found.iter().filter(|(name, _value)| name == CACHE_CONTROL);
            let rules: Vec<_> = rules.map(|(_name, value)| value.as_bytes()).collect();
            assert_eq!(rules, [expected.as_bytes()]);
        }
    }
}
