//! The web handler of the served client answers one request.

use std::sync::Arc;

use perennial_core::client::ClientCore;
use perennial_core::web::{
    AccessGrant, AccessNeed, Bytes, Method, RequestParts, ServedHosts, StatusCode, Verdict,
    WebHandler,
};

use super::LifeFailure;

/// The route of the request: the facts of the handler.
const META_PATH: &str = "/api/meta";

/// The grant of a host that allows every verdict that `need` asks.
fn allowing_grant(need: AccessNeed) -> AccessGrant {
    match need {
        AccessNeed::Public => AccessGrant {
            view: Verdict::NotAsked,
            act: Verdict::NotAsked,
        },
        AccessNeed::View => AccessGrant {
            view: Verdict::Allowed,
            act: Verdict::NotAsked,
        },
        AccessNeed::ViewReportAct | AccessNeed::ViewAndAct => AccessGrant {
            view: Verdict::Allowed,
            act: Verdict::Allowed,
        },
    }
}

/// Mounts the web handler of `client` (commands off) and asks it for
/// `/api/meta`: it answers 200.
///
/// Errors: [`LifeFailure::Unexpected`] for another status.
pub async fn one_request(client: &Arc<ClientCore>) -> Result<(), LifeFailure> {
    let handler = WebHandler::from_client(Arc::clone(client), ServedHosts::Every, false);
    let method = Method::GET;
    let access = handler.route_access(&method, META_PATH);
    let request = RequestParts {
        method,
        path: META_PATH.to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
        host: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let response = handler.handle(request, allowing_grant(access.need)).await;
    match response.status {
        StatusCode::OK => {
            println!("the web handler answered {META_PATH}");
            Ok(())
        }
        other => Err(LifeFailure::unexpected("the web request", &other)),
    }
}
