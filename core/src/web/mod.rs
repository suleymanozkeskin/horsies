//! The framework-neutral web handler that a host framework mounts
//! ([`WebHandler`]): the read routes of the v9 reads, their access guards,
//! the schema gate and the embedded page. The host runs the user's access
//! policy and passes its verdicts with each request.

mod app;
mod auth;
mod child_exits;
mod closed_values;
mod codec;
mod commands;
mod common;
mod due_history;
mod event_json;
mod feed_stream;
mod fleet_now;
mod fleet_route;
mod handler;
mod limit_keys;
mod limit_load;
mod name_list;
mod ops_routes;
mod page_policy;
mod recent_tasks;
mod refusal_answer;
mod routes;
mod run_filters;
mod run_history;
mod run_parts;
mod schedule_fires;
mod schema;
mod served_hosts;
mod spa;
mod started_by;
mod step_timing;
mod style_sheet;
mod time_text;
mod trace_link;
mod view;
mod worker_configuration;
mod worker_facts;
mod worker_load;

pub use auth::{INTENT_HEADER, INTENT_VALUE};
/// The body type of the handler's request and response parts, from the
/// `bytes` crate: no web framework's own type.
pub use bytes::Bytes;
pub use handler::{
    path_below_mount, refusal_by_policy, route_access, AccessGrant, AccessNeed, Actions,
    RequestParts, ResponseParts, RouteAccess, Verdict, WebHandler, WebHandlerConfig,
    MAX_REQUEST_BODY_BYTES, MAX_RESPONSE_BYTES,
};
/// The HTTP types of the handler's request and response parts, from the
/// `http` crate: no web framework's own type.
pub use http::{HeaderName, HeaderValue, Method, StatusCode};
pub use served_hosts::{HostName, ServedHosts, ServedHostsRefused};
pub use spa::{WebUiConfig, ASSETS_MISSING_DETAIL};
pub use style_sheet::{StyleSheetUrl, StyleSheetUrlRefused};
pub use trace_link::{
    TraceLink, TraceLinkRefusal, TraceLinkTemplate, MAX_TRACE_LINK_TEMPLATE_BYTES,
    TRACE_ID_PLACEHOLDER,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod action_tests;

#[cfg(test)]
mod closed_values_tests;

#[cfg(test)]
mod db_tests;

#[cfg(test)]
mod limit_reads_tests;

#[cfg(test)]
mod read_count_tests;

#[cfg(test)]
mod recent_tasks_tests;

#[cfg(test)]
mod run_history_tests;

#[cfg(test)]
mod schedule_fires_tests;

#[cfg(test)]
mod started_by_tests;

#[cfg(test)]
mod step_timing_tests;

#[cfg(test)]
mod step_view_tests;

#[cfg(test)]
mod schema_gate_tests;

#[cfg(test)]
mod fleet_tests;

#[cfg(test)]
mod page_contract_tests;

#[cfg(test)]
mod read_suite_tests;

#[cfg(test)]
mod run_detail_tests;
