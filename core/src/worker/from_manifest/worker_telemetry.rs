//! The telemetry of a booting worker: its metric registry, the telemetry
//! value that its points record in, its metrics endpoint, and the inputs of
//! its handler child.
//!
//! A worker whose manifest names a metrics address (the `Telemetry` metrics
//! port of its Worker) records its metrics and serves them. A worker whose app has an event
//! handler, or that asks for worker-ended spans, also records its metrics and
//! offers its events to an event queue for the handler child, with or
//! without an address. A worker with neither records nothing: each point is
//! one branch, and the snapshot shows the endpoint `off`.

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
use crate::worker::executor::handler_child::{
    span_link, HandlerChildMetrics, SpanQueue, WorkerEndedSpans,
};
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::telemetry::{
    EventQueue, SentEventTypes, TelemetryOn, WorkerTelemetry, EVENT_QUEUE_BYTE_BOUND,
    EVENT_QUEUE_CAPACITY,
};
use perennial_core_model::core::task::DeclaredErrorCodes;
use perennial_core_model::events::WorkerIdText;
use perennial_core_model::worker_manifest::{
    EventHandlers, WorkerEndedSpans as ManifestWorkerEndedSpans,
};
use perennial_core_telemetry::telemetry::declared::warn_folded_names;
use perennial_core_telemetry::telemetry::registry::WorkerFacts;
use perennial_core_telemetry::telemetry::worker_registry::{
    worker_registry, WorkerNames, WorkerRegistry,
};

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

/// What the handler child of a worker needs from the telemetry boot.
pub(super) enum HandlerChildNeed {
    /// The app has no event handler and exports no worker-ended spans: the
    /// worker starts no handler child.
    NotNeeded,
    /// The worker starts a handler child with these inputs.
    Needed(Box<HandlerChildInputs>),
}

/// The inputs of the handler child supervision: the queue of the events,
/// the queue of the span frames and the metric handles.
pub(super) struct HandlerChildInputs {
    pub(super) events: EventQueue,
    pub(super) spans: SpanQueue,
    pub(super) metrics: HandlerChildMetrics,
    /// The setting of the worker for the spans of the attempts that it ends:
    /// the handler child gets it in its init frame.
    pub(super) ended_spans_setting: ManifestWorkerEndedSpans,
}

/// The telemetry of a booting worker and what its handler child needs.
pub(super) struct TelemetryBoot {
    pub(super) parts: WorkerTelemetryParts,
    pub(super) handler_child: HandlerChildNeed,
}

/// The event types that the handlers of `manifest` take. Pure.
fn sent_types_of(handlers: &EventHandlers) -> SentEventTypes {
    match handlers {
        EventHandlers::Handlers { handlers } => {
            SentEventTypes::of(handlers.handlers().iter().map(|handler| handler.event_type))
        }
        EventHandlers::NoHandlers => SentEventTypes::of([]),
    }
}

/// Whether the worker starts a handler child: the app has an event handler,
/// or it asked for the spans of the attempts that the worker ends. Pure.
fn handler_child_wanted(manifest: &perennial_core_model::worker_manifest::WorkerManifest) -> bool {
    match (&manifest.handlers, &manifest.worker_ended_spans) {
        (EventHandlers::Handlers { .. }, _) => true,
        (EventHandlers::NoHandlers, ManifestWorkerEndedSpans::MakeSpans { .. }) => true,
        (EventHandlers::NoHandlers, ManifestWorkerEndedSpans::NoSpans) => false,
    }
}

/// The telemetry of the worker `worker_id` of `start` and `plan`, whose metrics
/// endpoint `endpoint` runs already and serves the metrics from now on.
///
/// A worker with no metrics address and no handler child gets
/// [`WorkerTelemetryParts::off`]. A worker whose app has an event handler,
/// or that makes worker-ended spans, records its events in an event queue
/// for its handler child, with or without a metrics address.
pub(super) fn telemetry_parts_of(
    start: &WorkerStart,
    plan: &BootPlan,
    worker_id: i32,
    endpoint: WorkerEndpoint,
) -> TelemetryBoot {
    let wanted = handler_child_wanted(&start.manifest);
    if matches!(endpoint, WorkerEndpoint::NoMetricsEndpoint) && !wanted {
        return TelemetryBoot {
            parts: WorkerTelemetryParts::off(),
            handler_child: HandlerChildNeed::NotNeeded,
        };
    }
    let registry = registry_of(start, plan, worker_id);
    endpoint.serve_registry(&registry);
    match wanted {
        false => TelemetryBoot {
            parts: WorkerTelemetryParts {
                telemetry: WorkerTelemetry::On(Arc::new(metrics_only(&registry))),
                endpoint,
                ended_spans: WorkerEndedSpans::NoSpans,
            },
            handler_child: HandlerChildNeed::NotNeeded,
        },
        true => with_handler_child(start, worker_id, registry, endpoint),
    }
}

/// Telemetry that records metrics and offers events to a handler child.
fn with_handler_child(
    start: &WorkerStart,
    worker_id: i32,
    registry: Arc<perennial_core_telemetry::telemetry::registry::Registry>,
    endpoint: WorkerEndpoint,
) -> TelemetryBoot {
    let metrics = match HandlerChildMetrics::of(&registry) {
        Ok(metrics) => metrics,
        Err(refused) => {
            panic!("a worker registry holds the metrics of the handler child: {refused}")
        }
    };
    let (on, events) = match TelemetryOn::with_event_queue(
        registry,
        EVENT_QUEUE_CAPACITY,
        EVENT_QUEUE_BYTE_BOUND,
        sent_types_of(&start.manifest.handlers),
    ) {
        Ok(linked) => linked,
        Err(refused) => panic!("a worker registry holds the metrics of the points: {refused}"),
    };
    let (link, spans) = span_link();
    let ended_spans = match &start.manifest.worker_ended_spans {
        ManifestWorkerEndedSpans::MakeSpans { .. } => WorkerEndedSpans::ToHandlerChild {
            link,
            worker_id: match WorkerIdText::new(worker_id.to_string()) {
                Ok(text) => text,
                Err(over) => {
                    panic!("a worker id of an integer has at most 11 characters: {over:?}")
                }
            },
        },
        ManifestWorkerEndedSpans::NoSpans => WorkerEndedSpans::NoSpans,
    };
    TelemetryBoot {
        parts: WorkerTelemetryParts {
            telemetry: WorkerTelemetry::On(Arc::new(on)),
            endpoint,
            ended_spans,
        },
        handler_child: HandlerChildNeed::Needed(Box::new(HandlerChildInputs {
            events,
            spans,
            metrics,
            ended_spans_setting: start.manifest.worker_ended_spans.clone(),
        })),
    }
}

fn metrics_only(
    registry: &Arc<perennial_core_telemetry::telemetry::registry::Registry>,
) -> TelemetryOn {
    match TelemetryOn::metrics_only(Arc::clone(registry)) {
        Ok(on) => on,
        Err(refused) => panic!("a worker registry holds the metrics of the points: {refused}"),
    }
}

/// The metric registry of the worker, with the names that the app declares.
fn registry_of(
    start: &WorkerStart,
    plan: &BootPlan,
    worker_id: i32,
) -> Arc<perennial_core_telemetry::telemetry::registry::Registry> {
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
        .listed()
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
    registry
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use serde_json::json;

    use super::*;
    use crate::worker::from_manifest::boot::plan_of;
    use crate::worker::from_manifest::tests::{definitions, start_of, worker_document_on};
    use perennial_core_model::core::child_command::ChildCommand;
    use perennial_core_model::core::served_app::ServedApp;
    use perennial_core_model::model_test_support::worker_manifests::parsed;

    #[test]
    fn a_handler_and_an_endpoint_share_one_telemetry_registry() {
        let command = ChildCommand {
            program: "/bin/true".into(),
            args: Vec::new(),
        };
        let mut document =
            worker_document_on("postgresql://perennial@127.0.0.1:1/perennial", &command);
        document["metrics_endpoint"] =
            json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": 9100});
        document["handlers"] = json!({"kind": "HANDLERS", "handlers": [
            {"name": "app.hooks.on_end", "event_type": "FeedNotice"}
        ]});
        let manifest = parsed(&document);
        let defs = definitions();
        let plan = plan_of(&manifest, &defs, &ServedApp::NoClient).expect("valid boot plan");
        let stopped = Arc::new(AtomicBool::new(false));
        let start = start_of(manifest, &stopped);

        let endpoint = WorkerEndpoint::of_setting(&start.manifest.metrics_endpoint);
        let boot = telemetry_parts_of(&start, &plan, 7, endpoint);

        let WorkerTelemetry::On(on) = &boot.parts.telemetry else {
            panic!("a worker with a handler and an endpoint records telemetry");
        };
        let _registry = on.registry();
        assert!(matches!(boot.handler_child, HandlerChildNeed::Needed(_)));
        #[cfg(feature = "metrics-endpoint")]
        {
            let WorkerEndpoint::Listen(endpoint) = &boot.parts.endpoint else {
                panic!("metrics_endpoint ListenAddress builds Listen");
            };
            assert!(
                Arc::ptr_eq(on.registry(), endpoint.registry()),
                "the worker telemetry and the metrics endpoint must share one registry"
            );
        }
    }
}
