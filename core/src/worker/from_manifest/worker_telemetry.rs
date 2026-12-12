//! The telemetry of a booting worker: its metric registry, the telemetry
//! value that its points record in, and its metrics endpoint.
//!
//! A worker whose manifest names a metrics address (`--metrics-listen`)
//! records its metrics and serves them. A worker with no address records
//! nothing: each point is one branch, and the snapshot shows the endpoint
//! `off`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::Arc;

use super::boot::BootPlan;
use super::WorkerStart;
use crate::core::task::DeclaredErrorCodes;
use crate::telemetry::declared::warn_folded_names;
use crate::telemetry::listen::ListenAddress;
use crate::telemetry::registry::WorkerFacts;
use crate::telemetry::worker::{TelemetryOn, WorkerTelemetry};
use crate::telemetry::worker_registry::{worker_registry, WorkerNames, WorkerRegistry};
use crate::worker::executor::handler_child::WorkerEndedSpans;
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker_manifest::MetricsEndpoint;

/// What a worker holds for its telemetry.
#[derive(Clone)]
pub(super) struct WorkerTelemetryParts {
    /// The value that the points of the worker record in.
    pub(super) telemetry: WorkerTelemetry,
    /// The metrics endpoint of the worker.
    pub(super) endpoint: WorkerEndpoint,
    /// Where the facts of the spans of the attempts that the worker ended
    /// go: none while the worker starts no handler child.
    pub(super) ended_spans: WorkerEndedSpans,
}

impl WorkerTelemetryParts {
    /// A worker with no telemetry.
    pub(super) fn off() -> Self {
        Self {
            telemetry: WorkerTelemetry::Off,
            endpoint: WorkerEndpoint::NoMetricsEndpoint,
            ended_spans: WorkerEndedSpans::NoSpans,
        }
    }
}

/// The custom error codes of the app that pass the code rule, each once.
/// A code that fails the rule is not declared: its samples count as
/// `undeclared`, and the start logs one WARNING line. Pure but for that
/// line.
pub(super) fn declared_codes_of(codes: &[String]) -> DeclaredErrorCodes {
    let unique: BTreeSet<&str> = codes.iter().map(String::as_str).collect();
    let accepted: Vec<&str> = unique
        .into_iter()
        .filter(|code| DeclaredErrorCodes::parse([*code]).is_ok())
        .collect();
    match DeclaredErrorCodes::parse(accepted) {
        Ok(declared) => declared,
        Err(refused) => {
            tracing::warn!(
                "the error codes of the app could not all be declared as metric label values: \
                 {refused}"
            );
            DeclaredErrorCodes::NONE
        }
    }
}

/// The telemetry of the worker `worker_id` of `start` and `plan`.
///
/// A worker with no metrics address gets [`WorkerTelemetryParts::off`].
pub(super) fn telemetry_parts_of(
    start: &WorkerStart,
    plan: &BootPlan,
    worker_id: i32,
) -> WorkerTelemetryParts {
    let address = match &start.manifest.metrics_endpoint {
        MetricsEndpoint::ListenAddress { host, port } => ListenAddress::new(host.clone(), *port),
        MetricsEndpoint::NoMetricsEndpoint => return WorkerTelemetryParts::off(),
    };
    let definitions = &start.definitions;
    let tasks: Vec<String> = definitions
        .tasks
        .iter()
        .map(|task| task.name.clone())
        .collect();
    let queues: Vec<String> = plan
        .served
        .declarations()
        .into_iter()
        .map(|queue| queue.name)
        .collect();
    let workflows: Vec<String> = definitions
        .workflows
        .iter()
        .map(|workflow| workflow.name.clone())
        .collect();
    let schedules: Vec<String> = definitions
        .code_schedules
        .iter()
        .map(|schedule| schedule.name.clone())
        .collect();
    let codes = declared_codes_of(&definitions.error_codes);
    let WorkerRegistry { registry, folded } = worker_registry(
        WorkerNames {
            tasks: &tasks,
            queues: &queues,
            workflows: &workflows,
            schedules: &schedules,
            error_codes: &codes,
        },
        WorkerFacts {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            profile: plan.selected.name.clone(),
            worker_id: worker_id.to_string(),
        },
    );
    warn_folded_names(&"the worker metrics", &folded);
    let on = match TelemetryOn::metrics_only(Arc::clone(&registry)) {
        Ok(on) => on,
        Err(refused) => panic!("a worker registry holds the metrics of the points: {refused}"),
    };
    WorkerTelemetryParts {
        telemetry: WorkerTelemetry::On(Arc::new(on)),
        endpoint: endpoint_of(address, registry),
        ended_spans: WorkerEndedSpans::NoSpans,
    }
}

/// The endpoint of `address` that serves `registry`; none without the
/// `metrics-endpoint` feature.
#[cfg(feature = "metrics-endpoint")]
fn endpoint_of(
    address: ListenAddress,
    registry: Arc<crate::telemetry::registry::Registry>,
) -> WorkerEndpoint {
    WorkerEndpoint::Listen(Arc::new(
        crate::worker::metrics_endpoint::ListenEndpoint::new(address, registry),
    ))
}

#[cfg(not(feature = "metrics-endpoint"))]
fn endpoint_of(
    _address: ListenAddress,
    _registry: Arc<crate::telemetry::registry::Registry>,
) -> WorkerEndpoint {
    WorkerEndpoint::NoMetricsEndpoint
}
