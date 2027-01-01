//! `CoreWebHandler`: N-API wrapper around `perennial_core::web::WebHandler`.

use std::collections::BTreeMap;
use std::sync::Arc;

use napi::bindgen_prelude::{Object, Uint8Array};
use napi::Env;
use napi_derive::napi;
use perennial_core::web::{
    path_below_mount, AccessGrant, AccessNeed, HeaderName, HeaderValue, Method, RequestParts,
    ResponseParts, RouteAccess, ServedHosts, StyleSheetUrl, TraceLink, TraceLinkTemplate, Verdict,
    WebHandler as CoreHandler, WebUiConfig, MAX_REQUEST_BODY_BYTES,
};

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::spawn_operation;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::client::CoreClient;
use crate::values::js_bytes::JsBytes;

#[napi(object)]
pub struct NativeWebHeader {
    pub name: String,
    pub value: String,
}

#[napi(object, object_to_js = false)]
pub struct NativeWebRequest {
    pub method: String,
    pub path: String,
    pub raw_query: Option<String>,
    pub intent_header: Option<String>,
    pub content_type: Option<String>,
    pub host: Option<String>,
    #[napi(ts_type = "Uint8Array")]
    pub body: JsBytes,
    pub base_path: String,
    pub view_verdict: String,
    pub act_verdict: String,
}

#[napi(object)]
pub struct NativeWebResponse {
    pub status: u16,
    pub headers: Vec<NativeWebHeader>,
    pub body: Uint8Array,
}

fn native_headers(headers: &[(HeaderName, HeaderValue)]) -> Vec<NativeWebHeader> {
    let native = headers.iter().map(|(name, value)| NativeWebHeader {
        name: name.as_str().to_owned(),
        value: String::from_utf8_lossy(value.as_bytes()).into_owned(),
    });
    native.collect()
}

impl From<ResponseParts> for NativeWebResponse {
    fn from(parts: ResponseParts) -> Self {
        let headers = native_headers(&parts.headers);
        Self {
            status: parts.status.as_u16(),
            headers,
            body: Uint8Array::new(Vec::from(parts.body)),
        }
    }
}

#[napi(object)]
pub struct NativeRouteAccess {
    pub kind: String,
}

impl From<RouteAccess> for NativeRouteAccess {
    fn from(access: RouteAccess) -> Self {
        let kind = match access.need {
            AccessNeed::Public => "PUBLIC",
            AccessNeed::View => "VIEW",
            AccessNeed::ViewReportAct => "VIEW_REPORT_ACT",
            AccessNeed::ViewAndAct => "VIEW_AND_ACT",
        };
        Self {
            kind: kind.to_owned(),
        }
    }
}

fn parse_method(text: &str) -> Result<Method, String> {
    Method::from_bytes(text.as_bytes()).map_err(|_| format!("invalid HTTP method {text:?}"))
}

/// The options of the page.
#[napi(object)]
pub struct NativeWebPage {
    pub trace_link: Option<String>,
    pub style_sheet_url: Option<String>,
}

/// The declared step limit of one durable function version of the app.
#[napi(object)]
pub struct NativeSegmentLimit {
    pub name: String,
    pub version: i32,
    pub step_limit: i32,
}

/// The declared step limits of the durable function versions of the app.
fn parse_segment_limits(
    entries: Vec<NativeSegmentLimit>,
) -> Result<BTreeMap<(String, i16), u32>, String> {
    let mut limits = BTreeMap::new();
    for entry in entries {
        let version = i16::try_from(entry.version).map_err(|_| {
            format!(
                "the segment limit version {} of {} is outside the workflow version bound",
                entry.version, entry.name
            )
        })?;
        if version < 1 {
            return Err(format!(
                "the segment limit version {version} of {} is below 1",
                entry.name
            ));
        }
        let limit = u32::try_from(entry.step_limit).map_err(|_| {
            format!(
                "the segment limit {} of {} is negative",
                entry.step_limit, entry.name
            )
        })?;
        let _previous = limits.insert((entry.name, version), limit);
    }
    Ok(limits)
}

fn parse_verdict(field: &str, text: &str) -> Result<Verdict, String> {
    match text {
        "ALLOWED" => Ok(Verdict::Allowed),
        "REFUSED" => Ok(Verdict::Refused),
        "NOT_ASKED" => Ok(Verdict::NotAsked),
        other => Err(format!("invalid {field} verdict {other:?}")),
    }
}

/// Framework-neutral web UI handler backed by one standalone `CoreClient`.
#[napi]
pub struct CoreWebHandler {
    inner: Arc<CoreHandler>,
}

#[napi]
impl CoreWebHandler {
    #[napi(ts_return_type = "NativeEnvelope<number>")]
    pub fn max_request_body_bytes(&self) -> Envelope<u32> {
        sync_call("CoreWebHandler.max_request_body_bytes", || {
            Envelope::Value(u32::try_from(MAX_REQUEST_BODY_BYTES).unwrap_or(u32::MAX))
        })
    }

    /// The headers of an answer that the client gives itself.
    #[napi(ts_return_type = "NativeEnvelope<Array<NativeWebHeader>>")]
    pub fn headers_of_own_answers(&self) -> Envelope<Vec<NativeWebHeader>> {
        sync_call("CoreWebHandler.headers_of_own_answers", || {
            Envelope::Value(native_headers(&self.inner.headers_of_own_answers()))
        })
    }

    /// The path of a request below its mount.
    #[napi(ts_return_type = "NativeEnvelope<string>")]
    pub fn path_below_mount(&self, path: String, base_path: String) -> Envelope<String> {
        sync_call("CoreWebHandler.path_below_mount", || {
            Envelope::Value(path_below_mount(&path, &base_path).to_owned())
        })
    }

    #[napi(ts_return_type = "NativeEnvelope<NativeRouteAccess>")]
    pub fn route_access(&self, method: String, path: String) -> Envelope<NativeRouteAccess> {
        sync_call("CoreWebHandler.route_access", || {
            match parse_method(&method) {
                Ok(m) => {
                    Envelope::Value(NativeRouteAccess::from(self.inner.route_access(&m, &path)))
                }
                Err(rule) => Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "CoreWebHandler.route_access".to_owned(),
                    rule,
                }),
            }
        })
    }

    /// The answer to a request whose access rule could not decide. The log gets `cause`.
    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWebResponse>>")]
    pub fn answer_to_a_failed_rule<'env>(
        &self,
        env: &'env Env,
        cause: String,
    ) -> napi::Result<Object<'env>> {
        let handler = Arc::clone(&self.inner);
        let name = "CoreWebHandler.answer_to_a_failed_rule";
        spawn_operation(env, name, CallKind::Read, move |_core| async move {
            NativeWebResponse::from(handler.answer_to_a_failed_rule(cause).await)
        })
    }

    #[napi(ts_return_type = "Promise<NativeEnvelope<NativeWebResponse>>")]
    pub fn handle<'env>(
        &self,
        env: &'env Env,
        request: NativeWebRequest,
    ) -> napi::Result<Object<'env>> {
        let handler = Arc::clone(&self.inner);
        let parsed = (|| -> Result<(RequestParts, AccessGrant, CallKind), String> {
            let method = parse_method(&request.method)?;
            let view = parse_verdict("view", &request.view_verdict)?;
            let act = parse_verdict("act", &request.act_verdict)?;
            let kind = match method == Method::POST {
                true => CallKind::Write,
                false => CallKind::Read,
            };
            let parts = RequestParts {
                method,
                path: request.path,
                raw_query: request.raw_query,
                intent_header: request.intent_header,
                content_type: request.content_type,
                host: request.host,
                body: request.body.into_vec().into(),
                base_path: request.base_path,
            };
            Ok((parts, AccessGrant { view, act }, kind))
        })();
        match parsed {
            Ok((parts, grant, kind)) => spawn_operation(
                env,
                "CoreWebHandler.handle",
                kind,
                move |_core| async move { NativeWebResponse::from(handler.handle(parts, grant).await) },
            ),
            Err(rule) => {
                let (deferred, promise) = env.create_deferred()?;
                crate::call::operation::resolve(
                    deferred,
                    Envelope::<NativeWebResponse>::Thrown(NativeThrown::ClientDefect {
                        subject: "CoreWebHandler.handle".to_owned(),
                        rule,
                    }),
                );
                Ok(promise)
            }
        }
    }
}

/// Create a `CoreWebHandler` from a standalone `CoreClient` that serves `hosts` (`null`: every host), with the declared step limit of each durable function
/// version of the app.
#[napi(ts_return_type = "NativeEnvelope<CoreWebHandler>")]
pub fn create_web_handler(
    client: &CoreClient,
    #[napi(ts_arg_type = "ReadonlyArray<string> | null")] hosts: Option<Vec<String>>,
    allow_commands: bool,
    page: NativeWebPage,
    segment_limits: Vec<NativeSegmentLimit>,
) -> Envelope<CoreWebHandler> {
    sync_call("create_web_handler", || {
        let Some(arc) = client.standalone_arc() else {
            return Envelope::Thrown(NativeThrown::ClientDefect {
                subject: "create_web_handler".to_owned(),
                rule: "WebUi requires a standalone Perennial client (not a TestRuntime client)"
                    .to_owned(),
            });
        };
        let hosts = match hosts.map(|names| ServedHosts::only(&names)) {
            None => ServedHosts::Every,
            Some(Ok(hosts)) => hosts,
            Some(Err(refused)) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "WebAccess.openToEveryCaller".to_owned(),
                    rule: format!("hosts: {refused}"),
                });
            }
        };
        let limits = match parse_segment_limits(segment_limits) {
            Ok(limits) => limits,
            Err(rule) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "create_web_handler".to_owned(),
                    rule,
                });
            }
        };
        let trace_link = match page.trace_link.as_deref().map(TraceLinkTemplate::parse) {
            None => TraceLink::Text,
            Some(Ok(template)) => TraceLink::Template(template),
            Some(Err(refused)) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "ops.webUi".to_owned(),
                    rule: format!("traceLink: {refused}"),
                });
            }
        };
        let custom_css_url = match page.style_sheet_url.as_deref().map(StyleSheetUrl::parse) {
            None => None,
            Some(Ok(url)) => Some(url),
            Some(Err(refused)) => {
                return Envelope::Thrown(NativeThrown::ClientDefect {
                    subject: "ops.webUi".to_owned(),
                    rule: format!("styleSheetUrl: {refused}"),
                });
            }
        };
        let page = WebUiConfig {
            custom_css_url,
            trace_link,
        };
        Envelope::Value(CoreWebHandler {
            inner: Arc::new(CoreHandler::from_client_with_options(
                arc,
                hosts,
                allow_commands,
                page,
                limits,
            )),
        })
    })
}

#[cfg(all(test, not(target_env = "musl")))]
mod efficiency_tests {
    use perennial_core::web::{Bytes, ResponseParts, StatusCode};

    use super::NativeWebResponse;

    #[test]
    fn web_response_from_parts_copies_no_body() {
        let body = Bytes::from(vec![b'x'; 65_536]);
        let parts = ResponseParts {
            status: StatusCode::OK,
            headers: Vec::new(),
            body,
        };
        let (resp, counts) =
            crate::efficiency_alloc::measure_allocs(|| NativeWebResponse::from(parts));
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.len(), 65_536);
        assert_eq!(
            counts.large_allocs, 0,
            "web_handler: expected 0 large (>=64 KiB) body copies in NativeWebResponse::from, observed {} ({} bytes)",
            counts.large_allocs, counts.bytes
        );
    }
}
