//! `CoreWebHandler`: N-API wrapper around `horsies_core::web::WebHandler`.

use std::sync::Arc;

use horsies_core::web::{
    AccessGrant, AccessNeed, Method, RequestParts, ResponseParts, RouteAccess, Verdict,
    WebHandler as CoreHandler, MAX_REQUEST_BODY_BYTES,
};
use napi::bindgen_prelude::{Object, Uint8Array};
use napi::Env;
use napi_derive::napi;

use crate::call::guard::{sync_call, CallKind};
use crate::call::operation::spawn_operation;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::client::CoreClient;

#[napi(object)]
pub struct NativeWebHeader {
    pub name: String,
    pub value: String,
}

#[napi(object)]
pub struct NativeWebRequest {
    pub method: String,
    pub path: String,
    pub raw_query: Option<String>,
    pub intent_header: Option<String>,
    pub content_type: Option<String>,
    pub body: Uint8Array,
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

impl From<ResponseParts> for NativeWebResponse {
    fn from(parts: ResponseParts) -> Self {
        let headers = parts
            .headers
            .iter()
            .map(|(name, value)| NativeWebHeader {
                name: name.as_str().to_owned(),
                value: String::from_utf8_lossy(value.as_bytes()).into_owned(),
            })
            .collect();
        Self {
            status: parts.status.as_u16(),
            headers,
            body: Uint8Array::new(parts.body.to_vec()),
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
                body: request.body.to_vec().into(),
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

/// Create a `CoreWebHandler` from a standalone `CoreClient`.
#[napi(ts_return_type = "NativeEnvelope<CoreWebHandler>")]
pub fn create_web_handler(client: &CoreClient, allow_commands: bool) -> Envelope<CoreWebHandler> {
    sync_call("create_web_handler", || match client.standalone_arc() {
        Some(arc) => Envelope::Value(CoreWebHandler {
            inner: Arc::new(CoreHandler::from_client(arc, allow_commands)),
        }),
        None => Envelope::Thrown(NativeThrown::ClientDefect {
            subject: "create_web_handler".to_owned(),
            rule: "WebUi requires a standalone Horsies client (not a TestRuntime client)"
                .to_owned(),
        }),
    })
}
