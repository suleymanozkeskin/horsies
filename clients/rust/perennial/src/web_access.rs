//! The web UI of a client: who reaches it, the verdicts that the core asks for one request, and the answer.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::pin::Pin;
use std::sync::Arc;

use perennial_core::web::{
    AccessGrant, AccessNeed, HeaderName, HeaderValue, Method, RequestParts, ResponseParts,
    ServedHosts, Verdict, WebHandler, WebUiConfig, path_below_mount,
};

use crate::client::{
    AccessRuleFailed, WebAccessLevel, WebAccessRequest, WebUiRequest, WebUiResponse,
};
use crate::client_shared::ClientShared;

/// The answer of a rule.
type LevelFuture = Pin<Box<dyn Future<Output = Result<WebAccessLevel, AccessRuleFailed>> + Send>>;

/// The callers that a [`WebAccess`](crate::client::WebAccess) names.
#[derive(Clone)]
pub(crate) enum Callers {
    /// The rule of the app decides about each request.
    CheckedByRule(Arc<dyn Fn(WebAccessRequest) -> LevelFuture + Send + Sync>),
    /// Every caller, under these host names.
    Every { hosts: Vec<String> },
}

impl std::fmt::Debug for Callers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Callers::CheckedByRule(_rule) => f.write_str("CheckedBy(..)"),
            Callers::Every { hosts } => f.debug_tuple("OpenToEveryCaller").field(hosts).finish(),
        }
    }
}

impl Callers {
    pub(crate) fn checked_by<F, Answer>(rule: F) -> Callers
    where
        F: Fn(WebAccessRequest) -> Answer + Send + Sync + 'static,
        Answer: Future<Output = Result<WebAccessLevel, AccessRuleFailed>> + Send + 'static,
    {
        Callers::CheckedByRule(Arc::new(move |request| Box::pin(rule(request))))
    }

    /// What the caller of `request` may do.
    async fn level_of(
        &self,
        request: WebAccessRequest,
    ) -> Result<WebAccessLevel, AccessRuleFailed> {
        match self {
            Callers::CheckedByRule(rule) => rule(request).await,
            Callers::Every { hosts: _ } => Ok(WebAccessLevel::ViewAndCommand),
        }
    }
}

/// The handler of the web UI of `shared` with the options `page`, and with the declared segment step limit of each
/// durable function version. A list of hosts that names none, or a text that is no host name, is a defect.
pub(crate) fn handler(
    shared: &ClientShared,
    callers: &Callers,
    allow_commands: bool,
    page: WebUiConfig,
) -> WebHandler {
    let hosts = match callers {
        Callers::CheckedByRule(_rule) => ServedHosts::Every,
        Callers::Every { hosts } => match ServedHosts::only(hosts) {
            Ok(hosts) => hosts,
            Err(refused) => {
                crate::link::defect("ops.web_ui".to_owned(), format!("hosts: {refused}"))
            }
        },
    };
    WebHandler::from_client_with_options(
        shared.link.core_arc(),
        hosts,
        allow_commands,
        page,
        shared.registry.segment_limits(),
    )
}

/// `headers` with each name in lower case. The values of a repeated name are joined as HTTP joins them: a cookie with
/// `; `, another one with `, `. So a request with two hosts names no host that a web UI serves. Pure.
fn headers_by_name(headers: Vec<(String, String)>) -> BTreeMap<String, String> {
    let mut found = BTreeMap::new();
    for (mut name, value) in headers {
        name.make_ascii_lowercase();
        let joint = if name == "cookie" { "; " } else { ", " };
        match found.entry(name) {
            Entry::Vacant(free) => {
                let _value = free.insert(value);
            }
            Entry::Occupied(taken) => {
                let joined: &mut String = taken.into_mut();
                joined.push_str(joint);
                joined.push_str(&value);
            }
        }
    }
    found
}

/// Each header as the two texts that the server sends. Pure.
fn header_texts(headers: &[(HeaderName, HeaderValue)]) -> Vec<(String, String)> {
    let texts = headers.iter().map(|(name, value)| {
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        (name.as_str().to_owned(), value)
    });
    texts.collect()
}

/// The verdicts for a route that needs `need`, from a caller of the level `level`. A command needs the level and a web UI
/// that allows commands. Pure.
fn grant_of(need: AccessNeed, level: WebAccessLevel, allow_commands: bool) -> AccessGrant {
    let view = match level {
        WebAccessLevel::NoAccess => Verdict::Refused,
        WebAccessLevel::View | WebAccessLevel::ViewAndCommand => Verdict::Allowed,
    };
    let command = match (level, allow_commands) {
        (WebAccessLevel::NoAccess, _) => Verdict::NotAsked,
        (WebAccessLevel::ViewAndCommand, true) => Verdict::Allowed,
        (WebAccessLevel::ViewAndCommand, false) | (WebAccessLevel::View, _) => Verdict::Refused,
    };
    let (view, act) = match need {
        AccessNeed::Public => (Verdict::NotAsked, Verdict::NotAsked),
        AccessNeed::View => (view, Verdict::NotAsked),
        AccessNeed::ViewReportAct | AccessNeed::ViewAndAct => (view, command),
    };
    AccessGrant { view, act }
}

/// `WebUi::handle`. The rule of `callers` is not asked for a public route.
pub(crate) async fn handle(
    handler: &WebHandler,
    callers: &Callers,
    allow_commands: bool,
    request: WebUiRequest,
) -> WebUiResponse {
    let Ok(method) = Method::from_bytes(request.method.as_bytes()) else {
        let mut headers = header_texts(&handler.headers_of_own_answers());
        headers.push((
            "content-type".to_owned(),
            "text/plain; charset=utf-8".to_owned(),
        ));
        return WebUiResponse {
            status: 400,
            headers,
            body: format!("invalid HTTP method: {:?}", request.method).into_bytes(),
        };
    };
    let (full_path, raw_query) = match request.path.split_once('?') {
        Some((path, query)) => (path, Some(query.to_owned())),
        None => (request.path.as_str(), None),
    };
    let path = path_below_mount(full_path, &request.base_path).to_owned();
    let headers = headers_by_name(request.headers);
    let text_of = |name: &str| headers.get(name).cloned();
    let intent_header = text_of("x-perennial-intent");
    let content_type = text_of("content-type");
    // A server gives the host of an HTTP/2 request as `:authority`.
    let host = text_of("host").or_else(|| text_of(":authority"));
    let grant = match handler.route_access(&method, &path).need {
        AccessNeed::Public => grant_of(AccessNeed::Public, WebAccessLevel::NoAccess, false),
        need @ (AccessNeed::View | AccessNeed::ViewReportAct | AccessNeed::ViewAndAct) => {
            let asked = WebAccessRequest {
                method: request.method,
                path: path.clone(),
                headers,
            };
            match callers.level_of(asked).await {
                Ok(level) => grant_of(need, level, allow_commands),
                Err(AccessRuleFailed { cause }) => {
                    let answer = handler.answer_to_a_failed_rule(cause);
                    return web_ui_response_of(crate::link::with_defects(answer).await);
                }
            }
        }
    };
    let parts = RequestParts {
        method,
        path,
        raw_query,
        intent_header,
        content_type,
        host,
        body: request.body.into(),
        base_path: request.base_path,
    };
    let response = crate::link::with_defects(handler.handle(parts, grant)).await;
    web_ui_response_of(response)
}

/// The answer of the core as the server sends it.
fn web_ui_response_of(response: ResponseParts) -> WebUiResponse {
    WebUiResponse {
        status: response.status.as_u16(),
        headers: header_texts(&response.headers),
        body: response.body.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each need with each level, with the commands on and off.
    #[test]
    fn a_command_needs_the_level_and_the_switch_and_a_refused_view_asks_no_more() {
        use AccessNeed::{Public, View, ViewAndAct, ViewReportAct};
        use Verdict::{Allowed, NotAsked, Refused};
        use WebAccessLevel as Level;
        for allow_commands in [true, false] {
            let command = if allow_commands { Allowed } else { Refused };
            for (level, view, act) in [
                (Level::NoAccess, Refused, NotAsked),
                (Level::View, Allowed, Refused),
                (Level::ViewAndCommand, Allowed, command),
            ] {
                let grant = |need| grant_of(need, level, allow_commands);
                let both = AccessGrant { view, act };
                let none = AccessGrant {
                    view: NotAsked,
                    act: NotAsked,
                };
                assert_eq!(grant(Public), none, "{level:?}");
                assert_eq!(
                    grant(View),
                    AccessGrant {
                        view,
                        act: NotAsked
                    },
                    "{level:?}"
                );
                assert_eq!(grant(ViewReportAct), both, "{level:?} {allow_commands}");
                assert_eq!(grant(ViewAndAct), both, "{level:?} {allow_commands}");
            }
        }
    }

    #[test]
    fn a_repeated_header_is_one_name_with_its_values_joined() {
        let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
        let headers = headers_by_name(vec![
            pair("Host", "localhost"),
            pair("Cookie", "a=1"),
            pair("cookie", "b=2"),
            pair("HOST", "other.example"),
        ]);
        let expected = [
            pair("cookie", "a=1; b=2"),
            pair("host", "localhost, other.example"),
        ];
        assert_eq!(headers, BTreeMap::from(expected));
    }
}
