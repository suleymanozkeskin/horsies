//! The headers that every answer of the web handler carries: what a browser may load and
//! run for the page, that no page of another origin shows it in a frame, and that no cache
//! keeps the facts of a run.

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
use http::{HeaderName, HeaderValue};
use uuid::Uuid;

use super::style_sheet::{StyleSheetSite, StyleSheetUrl};

/// The cache rule of a built file of the page. Its name has the hash of its content, so a new
/// content has a new name: a browser may keep the file for a year, the longest time that RFC
/// 9111 names.
pub(crate) const BUILT_FILE_CACHE: &str = "private, max-age=31536000, immutable";

/// The secret of one answer with the page. The policy of that answer allows a style element with
/// it: a dialog of the page adds one, which stops the scroll of the page behind it.
#[derive(Debug)]
pub(crate) struct StyleNonce(String);

impl StyleNonce {
    /// A new secret: two UUIDs, because one has 122 random bits and the content policy standard
    /// asks for 128.
    pub(crate) fn new() -> Self {
        let (first, second) = (Uuid::new_v4().simple(), Uuid::new_v4().simple());
        Self(format!("{first}{second}"))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// What the policy of an answer says of the style elements in the page.
#[derive(Debug, Clone, Copy)]
pub(crate) enum StyleElements<'nonce> {
    Refused,
    With(&'nonce StyleNonce),
}

/// The content policy of one answer. A style sheet of another site adds that site for styles, and
/// for the fonts and the pictures that it names. Pure.
pub(crate) fn content_policy(
    style_sheet: Option<&StyleSheetUrl>,
    elements: StyleElements<'_>,
) -> HeaderValue {
    let site = match style_sheet.map(StyleSheetUrl::site) {
        None | Some(StyleSheetSite::Own) => String::new(),
        Some(StyleSheetSite::Other(origin)) => format!(" {origin}"),
    };
    let nonce = match elements {
        StyleElements::Refused => String::new(),
        StyleElements::With(nonce) => format!(" 'nonce-{}'", nonce.as_str()),
    };
    let policy = format!(
        "default-src 'self'; script-src 'self'; style-src 'self'{site}{nonce}; \
         font-src 'self'{site}; img-src 'self' data:{site}; object-src 'none'; \
         base-uri 'self'; form-action 'self'; frame-ancestors 'self'"
    );
    // A site has letters, digits, `.`, `-`, `:` and `/` only, and a nonce has hexadecimal digits.
    HeaderValue::from_str(&policy)
        .unwrap_or_else(|refused| unreachable!("the policy {policy:?} is a header: {refused}"))
}

/// The headers of the answers of one handler, made once for all requests.
#[derive(Debug, Clone)]
pub(crate) struct AnswerHeaders {
    content_policy: HeaderValue,
}

impl AnswerHeaders {
    /// The headers for a page that also loads `style_sheet`. Pure.
    pub(crate) fn new(style_sheet: Option<&StyleSheetUrl>) -> Self {
        let content_policy = content_policy(style_sheet, StyleElements::Refused);
        Self { content_policy }
    }

    /// Adds to `headers`, the ones of an answer, each header that they do not have. The page names
    /// a content policy of its own, and a built file a cache rule. An answer that names no cache
    /// rule can hold facts of a run, so no cache keeps it.
    pub(crate) fn add_to(&self, headers: &mut Vec<(HeaderName, HeaderValue)>) {
        for (name, value) in [
            (CONTENT_SECURITY_POLICY, self.content_policy.clone()),
            (X_FRAME_OPTIONS, HeaderValue::from_static("SAMEORIGIN")),
            (X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff")),
            (REFERRER_POLICY, HeaderValue::from_static("same-origin")),
            (CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ] {
            if headers.iter().all(|(present, _value)| present != name) {
                headers.push((name, value));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy_with(url: Option<&str>, elements: StyleElements<'_>) -> String {
        let url = url.map(|url| StyleSheetUrl::parse(url).expect("a style sheet URL"));
        let policy = content_policy(url.as_ref(), elements);
        policy.to_str().expect("ASCII").to_owned()
    }

    #[test]
    fn a_style_sheet_of_another_site_adds_that_site_and_one_of_the_own_site_nothing() {
        let own = policy_with(None, StyleElements::Refused);
        assert_eq!(policy_with(Some("/theme.css"), StyleElements::Refused), own);
        let other = policy_with(Some("https://cdn.example/x.css"), StyleElements::Refused);
        let expected = "style-src 'self' https://cdn.example; font-src 'self' https://cdn.example;";
        assert!(other.contains(expected), "{other}");
        assert!(other.contains("script-src 'self';"), "{other}");
    }

    #[test]
    fn a_nonce_is_of_one_answer_and_allows_style_elements_and_no_script() {
        let (first, second) = (StyleNonce::new(), StyleNonce::new());
        assert_ne!(first.as_str(), second.as_str());
        assert_eq!(first.as_str().len(), 64);
        let policy = policy_with(None, StyleElements::With(&first));
        let styles = format!("style-src 'self' 'nonce-{}';", first.as_str());
        assert!(policy.contains(&styles), "{policy}");
        assert_eq!(policy.matches("nonce-").count(), 1, "{policy}");
        assert!(!policy.contains("unsafe"), "{policy}");
    }

    #[test]
    fn a_header_that_an_answer_names_itself_stays_and_is_there_once() {
        let own_rule = HeaderValue::from_static(BUILT_FILE_CACHE);
        for (own, expected) in [(None, "no-store"), (Some(own_rule), BUILT_FILE_CACHE)] {
            let mut found: Vec<_> = own.map(|rule| (CACHE_CONTROL, rule)).into_iter().collect();
            AnswerHeaders::new(None).add_to(&mut found);
            assert_eq!(found.len(), 5);
            let rule = found.iter().find(|(name, _value)| name == CACHE_CONTROL);
            assert_eq!(
                rule.map(|(_name, value)| value.as_bytes()),
                Some(expected.as_bytes())
            );
        }
    }
}
