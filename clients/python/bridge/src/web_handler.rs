//! `WebHandler`: PyO3 bridge to `perennial_core::web::WebHandler`.
//!
//! The Python ASGI adapter checks `route_access` (pure), runs the user's
//! access policy for those verdicts only, and passes the request + `AccessGrant`
//! to `handle_async`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use perennial_core::catalog::InvalidCallCode;
use perennial_core::web::{
    AccessGrant as CoreGrant, AccessNeed, Bytes, HeaderName, HeaderValue, Method, RequestParts,
    ResponseParts, RouteAccess as CoreRouteAccess, ServedHosts, StyleSheetUrl, TraceLink,
    TraceLinkRefusal, TraceLinkTemplate, Verdict, WebHandler as CoreWebHandler, WebUiConfig,
    MAX_REQUEST_BODY_BYTES,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

use crate::bridge::completion_queue::call_async;
use crate::bridge::CallKind;
use crate::client::CoreClient;
use crate::errors::refusal_error;
use crate::process_core::core_for_call;

/// The access verdict set a request needs (`PUBLIC`, `VIEW`, `VIEW_REPORT_ACT`, `VIEW_AND_ACT`).
#[pyclass(module = "perennial._core", frozen, get_all)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteAccess {
    pub need: String,
}

impl RouteAccess {
    fn of(access: CoreRouteAccess) -> Self {
        let need = match access.need {
            AccessNeed::Public => "PUBLIC",
            AccessNeed::View => "VIEW",
            AccessNeed::ViewReportAct => "VIEW_REPORT_ACT",
            AccessNeed::ViewAndAct => "VIEW_AND_ACT",
        };
        Self {
            need: need.to_owned(),
        }
    }
}

fn verdict_text(verdict: Verdict) -> &'static str {
    match verdict {
        Verdict::Allowed => "ALLOWED",
        Verdict::Refused => "REFUSED",
        Verdict::NotAsked => "NOT_ASKED",
    }
}

fn parse_verdict(field: &str, text: &str) -> Result<Verdict, String> {
    match text {
        "ALLOWED" => Ok(Verdict::Allowed),
        "REFUSED" => Ok(Verdict::Refused),
        "NOT_ASKED" => Ok(Verdict::NotAsked),
        other => Err(format!(
            "{field} must be 'ALLOWED', 'REFUSED' or 'NOT_ASKED', not {other:?}"
        )),
    }
}

fn parse_method(method: &str) -> PyResult<Method> {
    Method::from_bytes(method.as_bytes())
        .map_err(|err| PyValueError::new_err(format!("method {method:?} is refused: {err}")))
}

/// The verdicts the host's run of the user's policy produced for one request.
#[pyclass(module = "perennial._core", frozen)]
#[derive(Clone, Copy, Debug)]
pub struct AccessGrant {
    grant: CoreGrant,
}

#[pymethods]
impl AccessGrant {
    #[new]
    #[pyo3(signature = (*, view, act))]
    fn new(view: &str, act: &str) -> PyResult<Self> {
        let view = parse_verdict("view", view).map_err(PyValueError::new_err)?;
        let act = parse_verdict("act", act).map_err(PyValueError::new_err)?;
        Ok(Self {
            grant: CoreGrant { view, act },
        })
    }

    #[getter]
    fn view(&self) -> &'static str {
        verdict_text(self.grant.view)
    }

    #[getter]
    fn act(&self) -> &'static str {
        verdict_text(self.grant.act)
    }
}

/// One HTTP request passed from the ASGI adapter to `WebHandler.handle_async`.
#[pyclass(module = "perennial._core", frozen)]
#[derive(Clone, Debug)]
pub struct WebRequest {
    parts: RequestParts,
    grant: CoreGrant,
}

#[pymethods]
impl WebRequest {
    #[new]
    #[pyo3(signature = (
        *, method, path, raw_query, intent_header, content_type, host, body, base_path, grant
    ))]
    fn new(
        method: &str,
        path: String,
        raw_query: Option<String>,
        intent_header: Option<String>,
        content_type: Option<String>,
        host: Option<String>,
        body: &Bound<'_, PyBytes>,
        base_path: String,
        grant: &Bound<'_, AccessGrant>,
    ) -> PyResult<Self> {
        Ok(Self {
            parts: RequestParts {
                method: parse_method(method)?,
                path,
                raw_query,
                intent_header,
                content_type,
                host,
                body: Bytes::copy_from_slice(body.as_bytes()),
                base_path,
            },
            grant: grant.get().grant,
        })
    }
}

/// One HTTP response returned from `WebHandler.handle_async`.
#[pyclass(module = "perennial._core", frozen)]
#[derive(Clone, Debug)]
pub struct WebResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Bytes,
}

/// Each header as the two texts that the ASGI adapter sends.
fn header_texts(headers: &[(HeaderName, HeaderValue)]) -> Vec<(String, String)> {
    let texts = headers.iter().map(|(name, value)| {
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        (name.as_str().to_owned(), value)
    });
    texts.collect()
}

impl WebResponse {
    fn of(parts: ResponseParts) -> Self {
        Self {
            status: parts.status.as_u16(),
            headers: header_texts(&parts.headers),
            body: parts.body,
        }
    }
}

#[pymethods]
impl WebResponse {
    #[getter]
    fn status(&self) -> u16 {
        self.status
    }

    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(
            py,
            self.headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str())),
        )
    }

    #[getter]
    fn body<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.body)
    }
}

/// The declared step limits of the durable function versions of the app:
/// `(workflow_name, version, max_steps_per_segment)` triples.
fn parse_segment_limits(value: &Bound<'_, PyAny>) -> PyResult<BTreeMap<(String, i16), u32>> {
    let mut limits = BTreeMap::new();
    for item in value.try_iter()? {
        let item = item?;
        let (name, version, limit): (String, i16, u32) = item.extract()?;
        let _prev = limits.insert((name, version), limit);
    }
    Ok(limits)
}

/// The error of a text that is no trace link template: `CODE|detail`, as of each other text form.
fn trace_link_error(refused: &TraceLinkRefusal) -> PyErr {
    let code = InvalidCallCode::TextFormMalformed.as_str();
    PyValueError::new_err(format!("{code}|{refused}"))
}

fn template_of(text: &str) -> PyResult<TraceLinkTemplate> {
    TraceLinkTemplate::parse(text).map_err(|refused| trace_link_error(&refused))
}

/// The template of `text`, or a `ValueError` with the code and the rule that does not hold.
#[pyfunction]
pub fn parse_trace_link(text: &str) -> PyResult<String> {
    template_of(text).map(|template| template.as_str().to_owned())
}

/// Framework-neutral web UI handler backed by one `CoreClient`.
#[pyclass(module = "perennial._core", frozen)]
pub struct WebHandler {
    inner: Arc<CoreWebHandler>,
}

#[pymethods]
impl WebHandler {
    /// `hosts`: the host names that the web UI serves; `None` serves every host. A `ValueError`
    /// names an empty list or the text that is no host name.
    #[new]
    #[pyo3(signature = (
        client, *, hosts, allow_commands, trace_link=None, style_sheet_url=None, segment_limits=None
    ))]
    fn new(
        client: &Bound<'_, CoreClient>,
        hosts: Option<Vec<String>>,
        allow_commands: bool,
        trace_link: Option<&str>,
        style_sheet_url: Option<String>,
        segment_limits: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let hosts = match hosts {
            None => ServedHosts::Every,
            Some(names) => ServedHosts::only(&names)
                .map_err(|refused| PyValueError::new_err(refused.to_string()))?,
        };
        let limits = match segment_limits {
            None => BTreeMap::new(),
            Some(value) => parse_segment_limits(value)?,
        };
        let page = WebUiConfig {
            custom_css_url: match style_sheet_url {
                None => None,
                Some(url) => Some(
                    StyleSheetUrl::parse(&url)
                        .map_err(|refused| PyValueError::new_err(refused.to_string()))?,
                ),
            },
            trace_link: match trace_link {
                None => TraceLink::Text,
                Some(text) => TraceLink::Template(template_of(text)?),
            },
        };
        Ok(Self {
            inner: Arc::new(CoreWebHandler::from_client_with_options(
                client.get().client(),
                hosts,
                allow_commands,
                page,
                limits,
            )),
        })
    }

    #[getter]
    fn max_request_body_bytes(&self) -> usize {
        MAX_REQUEST_BODY_BYTES
    }

    /// The headers of an answer that the ASGI adapter gives itself.
    fn headers_of_own_answers(&self) -> Vec<(String, String)> {
        header_texts(&self.inner.headers_of_own_answers())
    }

    fn route_access(&self, method: &str, path: &str) -> PyResult<RouteAccess> {
        let parsed = parse_method(method)?;
        Ok(RouteAccess::of(self.inner.route_access(&parsed, path)))
    }

    /// The answer to a request whose access rule could not decide. The log gets `cause`.
    fn answer_to_a_failed_rule_async<'py>(
        &self,
        py: Python<'py>,
        cause: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let handler = Arc::clone(&self.inner);
        let name = "WebHandler.answer_to_a_failed_rule_async";
        call_async(py, core, name, CallKind::Read, async move {
            WebResponse::of(handler.answer_to_a_failed_rule(cause).await)
        })
    }

    fn handle_async<'py>(
        &self,
        py: Python<'py>,
        request: &Bound<'py, WebRequest>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = core_for_call(py).map_err(refusal_error)?;
        let req = request.get().clone();
        let kind = match req.parts.method == Method::POST {
            true => CallKind::Write,
            false => CallKind::Read,
        };
        let handler = Arc::clone(&self.inner);
        call_async(py, core, "WebHandler.handle_async", kind, async move {
            WebResponse::of(handler.handle(req.parts, req.grant).await)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verdict_roundtrip() {
        for v in [Verdict::Allowed, Verdict::Refused, Verdict::NotAsked] {
            assert_eq!(parse_verdict("view", verdict_text(v)), Ok(v));
        }
        assert!(parse_verdict("act", "allowed").is_err());
    }

    #[test]
    fn web_response_headers_avoids_vec_clone() {
        Python::initialize();
        Python::attach(|py| {
            let resp = WebResponse {
                status: 200,
                headers: vec![
                    ("content-type".to_owned(), "text/html".to_owned()),
                    ("cache-control".to_owned(), "no-store".to_owned()),
                    ("x-frame-options".to_owned(), "DENY".to_owned()),
                ],
                body: Bytes::from_static(b"ok"),
            };
            let (hdrs, stats) = crate::efficiency_counts::measure_allocs(|| {
                resp.headers(py).expect("headers list")
            });
            assert_eq!(hdrs.len(), 3);
            assert_eq!(
                stats.allocs, 0,
                "WebResponse::headers made {} Rust heap allocations cloning Vec<(String, String)>",
                stats.allocs
            );
        });
    }
}
