//! OTLP trace exporters for the attempts of a worker.
//!
//! When a worker manifest carries an OTLP trace endpoint
//! (`WorkerEndedSpans::MakeSpans { endpoint }`), two exporters serve it:
//!
//! - [`OtlpEndedSpanMaker`] implements [`EndedSpanMaker`] for the handler
//!   child: for each attempt that the worker ended (its child never ended the
//!   span) it extracts any propagated W3C trace context from the attempt's
//!   [`BodyCarrier`], records the span with its attempt timestamps and
//!   attributes, emits a correlated `tracing` event on the active
//!   subscriber, and exports the span asynchronously over OTLP/HTTP (binary
//!   protobuf) via a batched [`SdkTracerProvider`].
//! - [`OtlpBodySpans`] implements [`BodySpans`] for a task child: it opens the
//!   span of each attempt when its body starts, in the trace of the send, and
//!   ends it when the child ends the attempt (the body returned, failed, or
//!   passed its deadline in a shared child). An attempt that the worker ends
//!   by killing its child never ends its span here: the worker sends the
//!   handler child its frame instead, so one attempt has one span.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{mpsc, Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::{Span, SpanKind, Status, Tracer, TracerProvider};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::runtime::Tokio;
use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;

use crate::client::config::OtlpEndpointText;
use crate::core::task::ExecutionMode;
use crate::telemetry::logged_step::LoggedStep;
use crate::telemetry::logs::{FieldForm, IdField};
use crate::worker::executor::child_host::{
    BodyCarrier, BodyOutcome, BodyRun, BodyRunKey, BodySpans, EndedAttempt, EndedSpanMaker,
    RunWorkflow,
};

/// Default OpenTelemetry service name for exported worker-ended spans.
const SERVICE_NAME: &str = "perennial";

/// Instrumentation scope name for worker-ended attempt spans.
const TRACER_SCOPE: &str = "perennial.worker";

/// How long a child waits for the export of its last spans when it stops. The
/// wait is bounded because an unreachable collector must not hold a child.
pub(crate) const STOP_FLUSH_BOUND: Duration = Duration::from_secs(2);

/// Why the OTLP trace exporter failed to build, flush, or shut down.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OtlpTraceError {
    /// Building the OTLP span exporter failed.
    #[error("failed to build OTLP trace exporter for {endpoint:?}: {detail}")]
    ExporterBuild { endpoint: String, detail: String },
    /// Flushing buffered spans failed.
    #[error("failed to flush OTLP trace spans: {detail}")]
    FlushFailed { detail: String },
    /// Shutting down the trace provider failed.
    #[error("failed to shut down OTLP trace provider: {detail}")]
    ShutdownFailed { detail: String },
}

/// Why no span can be sent to an OTLP trace endpoint, whatever the collector
/// does.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OtlpEndpointUnusable {
    /// The exporter does not parse the text. A text read from a file with a
    /// line end after it is one.
    #[error("the OTLP trace endpoint is no URI: {0}; a URI has no space and no line end")]
    NotAUri(#[from] http::uri::InvalidUri),
    /// The URI has another scheme, no scheme or no host.
    #[error(
        "the OTLP trace endpoint is no absolute http or https URL, as \
         http://localhost:4318/v1/traces is"
    )]
    NotAbsoluteHttp,
}

/// Checks that spans can be sent to `endpoint`: an absolute `http` or `https`
/// URL. It reads the text with the URI type of the exporter, so it refuses each
/// text that the exporter refuses. The error does not repeat the text, which
/// can hold a password. Pure.
///
/// Errors: [`OtlpEndpointUnusable`].
pub(crate) fn check_endpoint(endpoint: &OtlpEndpointText) -> Result<(), OtlpEndpointUnusable> {
    let uri: http::Uri = endpoint.as_str().parse()?;
    let over_http = matches!(uri.scheme_str(), Some("http" | "https"));
    let names_a_host = uri.host().is_some_and(|host| !host.is_empty());
    match over_http && names_a_host {
        true => Ok(()),
        false => Err(OtlpEndpointUnusable::NotAbsoluteHttp),
    }
}

/// An [`EndedSpanMaker`] that exports each worker-ended attempt as an
/// OpenTelemetry span over OTLP/HTTP (binary protobuf) and logs its
/// `trace_id`/`span_id` on the active `tracing` subscriber.
pub struct OtlpEndedSpanMaker {
    provider: SdkTracerProvider,
    propagator: TraceContextPropagator,
}

impl OtlpEndedSpanMaker {
    /// Builds an OTLP/HTTP binary-protobuf span exporter targeting `endpoint`
    /// with a batched background processor on the Tokio runtime.
    ///
    /// Errors: [`OtlpTraceError::ExporterBuild`] if the endpoint or HTTP client
    /// cannot be configured.
    pub fn from_endpoint(endpoint: &OtlpEndpointText) -> Result<Self, OtlpTraceError> {
        let exporter = SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(endpoint.as_str())
            .build()
            .map_err(|err| OtlpTraceError::ExporterBuild {
                endpoint: endpoint.as_str().to_owned(),
                detail: err.to_string(),
            })?;
        let resource = Resource::builder().with_service_name(SERVICE_NAME).build();
        let processor = BatchSpanProcessor::builder(exporter, Tokio).build();
        let provider = SdkTracerProvider::builder()
            .with_resource(resource)
            .with_span_processor(processor)
            .build();
        Ok(Self::from_provider(provider))
    }

    /// Wraps an already-configured [`SdkTracerProvider`].
    pub fn from_provider(provider: SdkTracerProvider) -> Self {
        Self {
            provider,
            propagator: TraceContextPropagator::new(),
        }
    }

    /// Flushes all buffered spans to the exporter.
    pub fn force_flush(&self) -> Result<(), OtlpTraceError> {
        self.provider
            .force_flush()
            .map_err(|err| OtlpTraceError::FlushFailed {
                detail: err.to_string(),
            })
    }

    /// Flushes and shuts down the underlying trace provider.
    pub fn shutdown(&self) -> Result<(), OtlpTraceError> {
        self.provider
            .shutdown()
            .map_err(|err| OtlpTraceError::ShutdownFailed {
                detail: err.to_string(),
            })
    }

    /// Extracts the parent OpenTelemetry context from `carrier`, or returns an
    /// empty root context when no W3C carrier is present.
    fn parent_context(&self, carrier: &BodyCarrier) -> Context {
        match carrier {
            BodyCarrier::Carrier(map) => self.propagator.extract(&MapExtractor(map)),
            BodyCarrier::NoCarrier => Context::new(),
        }
    }
}

impl EndedSpanMaker for OtlpEndedSpanMaker {
    fn make(&self, attempt: &EndedAttempt<'_>) {
        let parent_cx = self.parent_context(attempt.carrier);
        let tracer = self.provider.tracer(TRACER_SCOPE);
        let span_name = format!("perennial.task.{}", attempt.task_name);
        let builder = tracer
            .span_builder(span_name)
            .with_kind(SpanKind::Consumer)
            .with_start_time(SystemTime::from(attempt.started_at))
            .with_attributes(attempt_attributes(attempt));
        let mut span = tracer.build_with_context(builder, &parent_cx);
        span.set_status(Status::error(attempt.error_code.as_str()));
        let span_cx = span.span_context().clone();
        let step = LoggedStep::from(attempt.workflow);
        tracing::debug!(
            task_run_id = %attempt.task_id,
            attempt = attempt.attempt.get(),
            workflow_run_id = step.run_field(),
            step_seq = step.seq_field(),
            trace_id = %span_cx.trace_id(),
            span_id = %span_cx.span_id(),
            error_code = attempt.error_code.as_str(),
            "exported worker-ended attempt span"
        );
        span.end_with_timestamp(SystemTime::from(attempt.ended_at));
    }
}

/// Builds the OpenTelemetry span attributes for one worker-ended attempt.
fn attempt_attributes(attempt: &EndedAttempt<'_>) -> Vec<KeyValue> {
    let mut attrs = common_attributes(&AttemptFacts {
        task_id: attempt.task_id,
        task_name: attempt.task_name,
        queue_name: attempt.queue_name,
        attempt: attempt.attempt.get(),
        worker_id: attempt.worker_id,
        execution: attempt.execution,
        workflow: attempt.workflow,
    });
    attrs.push(KeyValue::new(
        "perennial.seat_end",
        attempt.seat_end.as_str(),
    ));
    attrs.push(KeyValue::new("error.type", attempt.error_code.as_str()));
    attrs
}

/// The attribute of an id on a span: `key` with the text form of the API of
/// the id (`wr_...`, `tr_...`, `wk_...`), made as the field of a log line is
/// made, so a span and a log line never differ. A value that is no id of
/// `field` keeps its own text, as it does on a line.
pub(crate) fn id_attribute(key: &'static str, field: IdField, id: &FieldForm) -> KeyValue {
    let text = field.api_text(id).unwrap_or_else(|| id.text());
    KeyValue::new(key, text)
}

/// The facts of an attempt that its span names, whoever ends it.
struct AttemptFacts<'a> {
    task_id: uuid::Uuid,
    task_name: &'a str,
    queue_name: &'a str,
    attempt: u32,
    worker_id: &'a str,
    execution: ExecutionMode,
    workflow: RunWorkflow,
}

/// The attributes that every attempt span has. Pure.
fn common_attributes(facts: &AttemptFacts<'_>) -> Vec<KeyValue> {
    let mut attrs = vec![
        id_attribute(
            "perennial.task.id",
            IdField::TaskRun,
            &FieldForm::Text(facts.task_id.to_string()),
        ),
        KeyValue::new("perennial.task.name", facts.task_name.to_owned()),
        KeyValue::new("perennial.queue.name", facts.queue_name.to_owned()),
        KeyValue::new("perennial.attempt", i64::from(facts.attempt)),
        id_attribute(
            "perennial.worker.id",
            IdField::Worker,
            &FieldForm::Text(facts.worker_id.to_owned()),
        ),
        KeyValue::new("perennial.execution", facts.execution.as_str()),
    ];
    match facts.workflow {
        RunWorkflow::InWorkflow {
            workflow_id,
            step_seq,
            root_workflow_id,
        } => {
            attrs.push(id_attribute(
                "perennial.workflow.id",
                IdField::WorkflowRun,
                &FieldForm::Text(workflow_id.to_string()),
            ));
            attrs.push(KeyValue::new(
                "perennial.step.seq",
                i64::from(step_seq.get()),
            ));
            attrs.push(id_attribute(
                "perennial.workflow.root_id",
                IdField::WorkflowRun,
                &FieldForm::Text(root_workflow_id.to_string()),
            ));
        }
        RunWorkflow::NotInWorkflow => {}
    }
    attrs
}

/// An [`BodySpans`] that exports the span of each attempt that a task child
/// ends, over OTLP/HTTP (binary protobuf), in the trace of the send of the
/// task.
///
/// [`BodySpans::open`] starts the span when the body starts and keeps it by
/// its run; [`BodySpans::close`] sets how the body ended and ends it. The
/// body runs inside no `tracing` span of its own (`Span::none()`).
///
/// The span of an isolated attempt starts to leave when its body ends, on a
/// thread of its own: the result of the attempt never waits for the collector.
/// The child waits for the last spans when it stops ([`BodySpans::finish`]).
pub struct OtlpBodySpans {
    maker: OtlpEndedSpanMaker,
    open: Mutex<HashMap<BodyRunKey, OpenAttemptSpan>>,
    early_flush: Arc<Mutex<EarlyFlush>>,
}

/// The flush of the spans of ended isolated attempts beside the work of the
/// child: at most one thread of a child does it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EarlyFlush {
    /// No thread flushes.
    Idle,
    /// A thread flushes the spans that ended before it began.
    Running,
    /// A span ended while the thread flushed: it flushes one more time.
    RunningWithOneMore,
}

/// The span of an attempt whose body runs, and what the child does for its
/// export when it ends.
struct OpenAttemptSpan {
    span: opentelemetry_sdk::trace::Span,
    execution: ExecutionMode,
}

impl OtlpBodySpans {
    /// Builds the exporter of `endpoint` with a batched background processor
    /// on the Tokio runtime that is entered.
    ///
    /// Errors: [`OtlpTraceError::ExporterBuild`] if the endpoint or HTTP client
    /// cannot be configured.
    pub fn from_endpoint(endpoint: &OtlpEndpointText) -> Result<Self, OtlpTraceError> {
        Ok(Self::from_maker(OtlpEndedSpanMaker::from_endpoint(
            endpoint,
        )?))
    }

    /// The spans of the bodies on the provider of `maker`.
    fn from_maker(maker: OtlpEndedSpanMaker) -> Self {
        Self {
            maker,
            open: Mutex::new(HashMap::new()),
            early_flush: Arc::new(Mutex::new(EarlyFlush::Idle)),
        }
    }

    /// Wraps an already-configured [`SdkTracerProvider`].
    pub fn from_provider(provider: SdkTracerProvider) -> Self {
        Self::from_maker(OtlpEndedSpanMaker::from_provider(provider))
    }

    /// Starts the export of the ended spans, and waits for nothing. While a
    /// thread already flushes, it flushes once more after its present flush.
    fn flush_beside_the_work(&self) {
        {
            let mut state = self
                .early_flush
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            match *state {
                EarlyFlush::Idle => *state = EarlyFlush::Running,
                EarlyFlush::Running | EarlyFlush::RunningWithOneMore => {
                    *state = EarlyFlush::RunningWithOneMore;
                    return;
                }
            }
        }
        let provider = self.maker.provider.clone();
        let state = Arc::clone(&self.early_flush);
        let _flusher = std::thread::spawn(move || flush_until_none_waits(&provider, &state));
    }

    /// Flushes the buffered spans to the exporter, waiting at most `bound`.
    /// Whether the flush finished in time does not change how an attempt
    /// ends: a slow or absent collector costs the spans, not the task.
    fn flush_within(&self, bound: Duration) {
        let provider = self.maker.provider.clone();
        let (done, flushed) = mpsc::channel::<()>();
        let _flusher = std::thread::spawn(move || {
            let outcome = provider.force_flush();
            if let Err(error) = &outcome {
                tracing::warn!("the spans of the attempts were not flushed: {error}");
            }
            let _ = done.send(());
        });
        if flushed.recv_timeout(bound).is_err() {
            tracing::warn!(
                "the spans of the attempts were not flushed within {bound:?}; the collector does \
                 not answer",
            );
        }
    }
}

/// Flushes `provider` until no span ended during the last flush, then gives
/// `state` back as idle. The exporter bounds each flush.
fn flush_until_none_waits(provider: &SdkTracerProvider, state: &Mutex<EarlyFlush>) {
    loop {
        if let Err(error) = provider.force_flush() {
            tracing::warn!("the span of an attempt was not flushed: {error}");
        }
        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
        match *state {
            EarlyFlush::RunningWithOneMore => *state = EarlyFlush::Running,
            EarlyFlush::Running | EarlyFlush::Idle => {
                *state = EarlyFlush::Idle;
                return;
            }
        }
    }
}

/// How a body ended, for its span.
struct EndedBody {
    /// The value of `perennial.attempt.end`.
    end: &'static str,
    /// The `error.type` of the span, when the end is an error.
    error_type: Option<String>,
}

/// How the span of a body that ended with `end` reads. Pure.
fn ended_body_of(end: &BodyOutcome<'_>) -> EndedBody {
    match end {
        BodyOutcome::Returned => EndedBody {
            end: "returned",
            error_type: None,
        },
        BodyOutcome::Failed { error_code } => EndedBody {
            end: "failed",
            error_type: Some(error_code.to_string()),
        },
        BodyOutcome::TimedOut => EndedBody {
            end: "timed_out",
            error_type: Some(crate::catalog::BuiltInCode::TaskTimeout.as_str().to_owned()),
        },
        BodyOutcome::StoppedAtDrain => EndedBody {
            end: "stopped_at_drain",
            error_type: None,
        },
        BodyOutcome::Cancelled => EndedBody {
            end: "cancelled",
            error_type: Some(crate::catalog::TASK_CANCELLED_CODE.to_owned()),
        },
        BodyOutcome::ClaimLost => EndedBody {
            end: "claim_lost",
            error_type: None,
        },
    }
}

impl BodySpans for OtlpBodySpans {
    fn open(&self, run: &BodyRun<'_>) -> tracing::Span {
        let parent_cx = self.maker.parent_context(run.carrier);
        let tracer = self.maker.provider.tracer(TRACER_SCOPE);
        let builder = tracer
            .span_builder(format!("perennial.task.{}", run.task_name))
            .with_kind(SpanKind::Consumer)
            .with_attributes(common_attributes(&AttemptFacts {
                task_id: run.task_id,
                task_name: run.task_name,
                queue_name: run.queue_name,
                attempt: run.attempt.get(),
                worker_id: run.worker_id,
                execution: run.execution,
                workflow: run.workflow,
            }));
        let span = tracer.build_with_context(builder, &parent_cx);
        let replaced = self
            .open
            .lock()
            .expect("the open span lock is not poisoned")
            .insert(
                run.key(),
                OpenAttemptSpan {
                    span,
                    execution: run.execution,
                },
            );
        assert!(
            replaced.is_none(),
            "the body of attempt {} of task {} opened twice",
            run.attempt.get(),
            run.task_id,
        );
        tracing::Span::none()
    }

    fn close(&self, run: BodyRunKey, _span: &tracing::Span, end: &BodyOutcome<'_>) {
        let open = self
            .open
            .lock()
            .expect("the open span lock is not poisoned")
            .remove(&run);
        let Some(OpenAttemptSpan {
            mut span,
            execution,
        }) = open
        else {
            panic!(
                "the body of attempt {} of task {} closed with no open span",
                run.attempt.get(),
                run.task_id,
            );
        };
        let ended = ended_body_of(end);
        span.set_attribute(KeyValue::new("perennial.attempt.end", ended.end));
        if let Some(error_type) = ended.error_type {
            span.set_status(Status::error(error_type.clone()));
            span.set_attribute(KeyValue::new("error.type", error_type));
        }
        span.end();
        match execution {
            ExecutionMode::Isolated => self.flush_beside_the_work(),
            ExecutionMode::SharedAsync | ExecutionMode::SharedThread => {}
        }
    }

    fn finish(&self) {
        self.flush_within(STOP_FLUSH_BOUND);
    }
}

/// Case-insensitive [`Extractor`] adapter over the stored trace carrier map.
struct MapExtractor<'a>(&'a BTreeMap<String, String>);

impl Extractor for MapExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        if let Some(value) = self.0.get(key) {
            return Some(value.as_str());
        }
        self.0
            .iter()
            .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
            .map(|(_, value)| value.as_str())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime};

    use chrono::{DateTime, Utc};
    use opentelemetry::trace::{SpanKind, Status};
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tracing::Level;
    use uuid::Uuid;

    use super::*;
    use crate::catalog::{BuiltInCode, SeatEndCode};
    use crate::core::task::error::{OperationalCode, TaskErrorCode};
    use crate::core::task::ExecutionMode;
    use crate::events::{AttemptNumber, StepNumber};
    use crate::telemetry::logs::{LogFormat, LogSubscriber};

    /// The API text of a workflow run id, as a span attribute and a log line show it.
    fn run_text(run_id: uuid::Uuid) -> String {
        crate::text_forms::WorkflowRunIdText(run_id)
            .to_text()
            .expect("a 16-byte workflow run id has a text form")
    }

    #[derive(Debug, Clone, Default)]
    struct CapturingExporter {
        spans: Arc<Mutex<Vec<SpanData>>>,
    }

    impl SpanExporter for CapturingExporter {
        async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
            self.spans.lock().expect("capturing lock").extend(batch);
            Ok(())
        }
    }

    fn sample_carrier() -> BodyCarrier {
        let mut map = BTreeMap::new();
        let _ = map.insert(
            "traceparent".to_owned(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
        );
        BodyCarrier::Carrier(map)
    }

    fn sample_attempt<'a>(
        carrier: &'a BodyCarrier,
        started_at: DateTime<Utc>,
        ended_at: DateTime<Utc>,
        workflow: RunWorkflow,
    ) -> EndedAttempt<'a> {
        EndedAttempt {
            task_id: Uuid::from_u128(0x0192_f3b4_5c6d_7e8f_9a0b_1c2d_3e4f_5a6b),
            task_name: "app.charge",
            queue_name: "payments",
            attempt: AttemptNumber::from_constant(2),
            worker_id: "worker-7",
            execution: ExecutionMode::Isolated,
            workflow,
            carrier,
            seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
            error_code: BuiltInCode::TaskTimeout,
            started_at,
            ended_at,
        }
    }

    #[test]
    fn otlp_ended_span_maker_extracts_parent_trace_and_sets_attempt_attributes() {
        let exporter = CapturingExporter::default();
        let captured = Arc::clone(&exporter.spans);
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .build();
        let maker = OtlpEndedSpanMaker::from_provider(provider);

        let started_at = DateTime::from_timestamp(1_700_000_000, 0).expect("start");
        let ended_at = DateTime::from_timestamp(1_700_000_005, 500_000_000).expect("end");
        let workflow_id = Uuid::from_u128(0x1111);
        let root_id = Uuid::from_u128(0x2222);
        let carrier = sample_carrier();
        let attempt = sample_attempt(
            &carrier,
            started_at,
            ended_at,
            RunWorkflow::InWorkflow {
                workflow_id,
                step_seq: StepNumber::try_from(3).expect("step 3"),
                root_workflow_id: root_id,
            },
        );

        let buf = Arc::new(Mutex::new(Vec::<u8>::new()));
        let subscriber =
            LogSubscriber::new(LogFormat::Json, Level::DEBUG, SharedBuf(Arc::clone(&buf)));
        tracing::subscriber::with_default(subscriber, || {
            maker.make(&attempt);
        });
        maker.force_flush().expect("flush");

        let spans = captured.lock().expect("lock spans");
        assert_eq!(spans.len(), 1);
        let span = &spans[0];
        assert_eq!(span.name, "perennial.task.app.charge");
        assert_eq!(
            span.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(span.parent_span_id.to_string(), "00f067aa0ba902b7");
        assert_eq!(span.start_time, SystemTime::from(started_at));
        assert_eq!(span.end_time, SystemTime::from(ended_at));
        assert_eq!(span.status, Status::error("TASK_TIMEOUT"));
        let attr = |key: &str| attribute_of(span, key);
        assert_eq!(attr("perennial.task.name").as_deref(), Some("app.charge"));
        assert_eq!(attr("perennial.queue.name").as_deref(), Some("payments"));
        assert_eq!(attr("perennial.attempt").as_deref(), Some("2"));
        assert_eq!(attr("perennial.worker.id").as_deref(), Some("worker-7"));
        assert_eq!(attr("perennial.execution").as_deref(), Some("ISOLATED"));
        assert_eq!(attr("error.type").as_deref(), Some("TASK_TIMEOUT"));
        assert_eq!(
            attr("perennial.workflow.id").as_deref(),
            Some(run_text(workflow_id).as_str())
        );
        assert_eq!(attr("perennial.step.seq").as_deref(), Some("3"));
        assert_eq!(attr("perennial.workflow.node_index"), None);
        assert_eq!(
            attr("perennial.workflow.root_id").as_deref(),
            Some(run_text(root_id).as_str())
        );

        let log_line = String::from_utf8(buf.lock().expect("buf").clone()).expect("utf8");
        assert!(
            log_line.contains("4bf92f3577b34da6a3ce929d0e0e4736"),
            "tracing log line must carry trace_id: {log_line}"
        );
        assert!(
            log_line.contains(&span.span_context.span_id().to_string()),
            "tracing log line must carry span_id: {log_line}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn otlp_ended_span_maker_exports_protobuf_over_http_to_local_collector() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local OTLP collector");
        let addr = listener.local_addr().expect("local addr");
        let received = Arc::new(Mutex::new(Vec::<u8>::new()));
        let server_buf = Arc::clone(&received);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept OTLP client");
            let mut req = Vec::new();
            let mut chunk = [0_u8; 4096];
            loop {
                let n = stream.read(&mut chunk).await.expect("read request");
                if n == 0 {
                    break;
                }
                req.extend_from_slice(&chunk[..n]);
                if let Some(pos) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&req[..pos]);
                    let content_len = headers
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    if req.len() >= pos + 4 + content_len {
                        break;
                    }
                }
            }
            *server_buf.lock().expect("store req") = req;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("write OTLP response");
        });

        let endpoint =
            OtlpEndpointText::new(format!("http://{addr}/v1/traces")).expect("valid endpoint");
        let maker = OtlpEndedSpanMaker::from_endpoint(&endpoint).expect("build OTLP maker");
        let started_at = DateTime::from_timestamp(1_700_000_000, 0).expect("start");
        let ended_at = DateTime::from_timestamp(1_700_000_003, 0).expect("end");
        let carrier = sample_carrier();
        let attempt = sample_attempt(&carrier, started_at, ended_at, RunWorkflow::NotInWorkflow);
        maker.make(&attempt);
        maker.force_flush().expect("force flush over HTTP");
        maker.shutdown().expect("shutdown OTLP provider");

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("collector finished in time")
            .expect("collector task ok");
        let raw = received.lock().expect("read received").clone();
        let raw_text = String::from_utf8_lossy(&raw);
        assert!(
            raw_text.starts_with("POST /v1/traces HTTP/1.1"),
            "expected OTLP POST /v1/traces, got: {raw_text}"
        );
        assert!(
            raw.windows(b"perennial.task.app.charge".len())
                .any(|w| w == b"perennial.task.app.charge"),
            "OTLP protobuf payload must contain span name"
        );
    }

    const SENT_TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const SENT_SPAN_ID: &str = "00f067aa0ba902b7";

    fn body_run<'a>(
        carrier: &'a BodyCarrier,
        execution: ExecutionMode,
        workflow: RunWorkflow,
    ) -> BodyRun<'a> {
        BodyRun {
            task_id: Uuid::from_u128(0x0192_f3b4_5c6d_7e8f_9a0b_1c2d_3e4f_5a6b),
            task_name: "app.charge",
            queue_name: "payments",
            attempt: AttemptNumber::from_constant(2),
            worker_id: "worker-7",
            execution,
            workflow,
            carrier,
        }
    }

    fn capturing_body_spans() -> (OtlpBodySpans, Arc<Mutex<Vec<SpanData>>>) {
        let exporter = CapturingExporter::default();
        let captured = Arc::clone(&exporter.spans);
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .build();
        (OtlpBodySpans::from_provider(provider), captured)
    }

    fn attribute_of(span: &SpanData, key: &str) -> Option<String> {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    }

    #[test]
    fn a_body_span_opens_in_the_trace_of_the_send_and_ends_when_the_body_closes() {
        let (spans, captured) = capturing_body_spans();
        let carrier = sample_carrier();
        let workflow_id = Uuid::from_u128(0x1111);
        let root_id = Uuid::from_u128(0x2222);
        let run = body_run(
            &carrier,
            ExecutionMode::SharedAsync,
            RunWorkflow::InWorkflow {
                workflow_id,
                step_seq: StepNumber::try_from(3).expect("step 3"),
                root_workflow_id: root_id,
            },
        );

        let handle = spans.open(&run);
        assert!(
            captured.lock().expect("lock spans").is_empty(),
            "a span that is open is not exported"
        );
        spans.close(run.key(), &handle, &BodyOutcome::Returned);

        let exported = captured.lock().expect("lock spans");
        assert_eq!(exported.len(), 1);
        let span = &exported[0];
        assert_eq!(span.name, "perennial.task.app.charge");
        assert_eq!(span.span_context.trace_id().to_string(), SENT_TRACE_ID);
        assert_eq!(span.parent_span_id.to_string(), SENT_SPAN_ID);
        assert_eq!(span.status, Status::Unset);
        assert_eq!(
            attribute_of(span, "perennial.attempt.end").as_deref(),
            Some("returned")
        );
        assert_eq!(attribute_of(span, "error.type"), None);
        assert_eq!(
            attribute_of(span, "perennial.attempt").as_deref(),
            Some("2")
        );
        assert_eq!(
            attribute_of(span, "perennial.execution").as_deref(),
            Some("SHARED_ASYNC")
        );
        assert_eq!(
            attribute_of(span, "perennial.workflow.id").as_deref(),
            Some(run_text(workflow_id).as_str())
        );
        assert_eq!(
            attribute_of(span, "perennial.step.seq").as_deref(),
            Some("3")
        );
        assert_eq!(attribute_of(span, "perennial.workflow.node_index"), None);
        assert_eq!(
            attribute_of(span, "perennial.workflow.root_id").as_deref(),
            Some(run_text(root_id).as_str())
        );
        assert!(span.end_time >= span.start_time);
    }

    #[test]
    fn a_body_span_of_a_task_outside_a_workflow_has_no_workflow_attribute() {
        let (spans, captured) = capturing_body_spans();
        let carrier = BodyCarrier::NoCarrier;
        let run = body_run(
            &carrier,
            ExecutionMode::SharedThread,
            RunWorkflow::NotInWorkflow,
        );
        let handle = spans.open(&run);
        spans.close(run.key(), &handle, &BodyOutcome::Returned);

        let exported = captured.lock().expect("lock spans");
        assert_eq!(exported.len(), 1);
        for key in [
            "perennial.workflow.id",
            "perennial.step.seq",
            "perennial.workflow.root_id",
        ] {
            assert_eq!(attribute_of(&exported[0], key), None, "{key}");
        }
        assert_eq!(
            exported[0].parent_span_id,
            opentelemetry::trace::SpanId::INVALID
        );
    }

    #[test]
    fn a_body_span_names_how_the_body_ended() {
        let timed_out = (BodyOutcome::TimedOut, "timed_out", Some("TASK_TIMEOUT"));
        let cancelled = (BodyOutcome::Cancelled, "cancelled", Some("TASK_CANCELLED"));
        let drained = (BodyOutcome::StoppedAtDrain, "stopped_at_drain", None);
        let lost = (BodyOutcome::ClaimLost, "claim_lost", None);
        let code = TaskErrorCode::BuiltIn(OperationalCode::UnhandledException.into());
        let failed = (
            BodyOutcome::Failed { error_code: &code },
            "failed",
            Some("UNHANDLED_EXCEPTION"),
        );
        for (outcome, end, error_type) in [timed_out, cancelled, drained, lost, failed] {
            let (spans, captured) = capturing_body_spans();
            let carrier = BodyCarrier::NoCarrier;
            let run = body_run(
                &carrier,
                ExecutionMode::SharedAsync,
                RunWorkflow::NotInWorkflow,
            );
            let handle = spans.open(&run);
            spans.close(run.key(), &handle, &outcome);

            let exported = captured.lock().expect("lock spans");
            assert_eq!(exported.len(), 1, "{end}");
            assert_eq!(
                attribute_of(&exported[0], "perennial.attempt.end").as_deref(),
                Some(end)
            );
            assert_eq!(
                attribute_of(&exported[0], "error.type").as_deref(),
                error_type,
                "{end}"
            );
            let status = match error_type {
                Some(code) => Status::error(code),
                None => Status::Unset,
            };
            assert_eq!(exported[0].status, status, "{end}");
        }
    }

    /// A collector on a local port. It reads each request; it answers `200`
    /// only when `answer` is `AnswerRequests`, else it holds the connection.
    enum CollectorAnswer {
        AnswerRequests,
        HoldConnections,
    }

    async fn spawn_collector(answer: CollectorAnswer) -> (OtlpEndpointText, Arc<Mutex<Vec<u8>>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind collector");
        let addr = listener.local_addr().expect("collector address");
        let received = Arc::new(Mutex::new(Vec::<u8>::new()));
        let stored = Arc::clone(&received);
        let _server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let stored = Arc::clone(&stored);
                let answers = matches!(answer, CollectorAnswer::AnswerRequests);
                let _connection = tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut chunk = [0_u8; 4096];
                    loop {
                        let Ok(read) = stream.read(&mut chunk).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&chunk[..read]);
                        stored
                            .lock()
                            .expect("store request")
                            .extend_from_slice(&chunk[..read]);
                        if answers && request_is_complete(&request) {
                            let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
                            if stream.write_all(reply).await.is_err() {
                                return;
                            }
                            request.clear();
                        }
                    }
                });
            }
        });
        let endpoint = OtlpEndpointText::new(format!("http://{addr}/v1/traces"))
            .expect("the collector endpoint is valid");
        (endpoint, received)
    }

    fn request_is_complete(request: &[u8]) -> bool {
        let Some(head_end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
            return false;
        };
        let head = String::from_utf8_lossy(&request[..head_end]);
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        request.len() >= head_end + 4 + length
    }

    fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle)
    }

    /// The child does not wait for the span, and the span does not wait for the
    /// timer of the batch or for the stop of the child.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_isolated_body_span_leaves_for_the_collector_after_the_body_closed() {
        let (endpoint, received) = spawn_collector(CollectorAnswer::AnswerRequests).await;
        let spans = OtlpBodySpans::from_endpoint(&endpoint).expect("build the exporter");
        let carrier = sample_carrier();
        let run = body_run(
            &carrier,
            ExecutionMode::Isolated,
            RunWorkflow::NotInWorkflow,
        );

        let handle = spans.open(&run);
        spans.close(run.key(), &handle, &BodyOutcome::Returned);

        let arrived = tokio::time::timeout(STOP_FLUSH_BOUND, async {
            while !contains_bytes(
                &received.lock().expect("read received"),
                b"perennial.task.app.charge",
            ) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(arrived.is_ok(), "the collector got no span");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_collector_that_never_answers_does_not_delay_the_end_of_an_isolated_body() {
        let (endpoint, _received) = spawn_collector(CollectorAnswer::HoldConnections).await;
        let spans = OtlpBodySpans::from_endpoint(&endpoint).expect("build the exporter");
        let carrier = BodyCarrier::NoCarrier;
        let run = body_run(
            &carrier,
            ExecutionMode::Isolated,
            RunWorkflow::NotInWorkflow,
        );

        let handle = spans.open(&run);
        let started = std::time::Instant::now();
        spans.close(run.key(), &handle, &BodyOutcome::Returned);
        let waited = started.elapsed();

        assert!(
            waited < STOP_FLUSH_BOUND,
            "the close waited for the collector: {waited:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_stop_of_a_child_hands_the_spans_of_its_shared_bodies_to_the_collector() {
        let (endpoint, received) = spawn_collector(CollectorAnswer::AnswerRequests).await;
        let spans = OtlpBodySpans::from_endpoint(&endpoint).expect("build the exporter");
        let carrier = BodyCarrier::NoCarrier;
        let run = body_run(
            &carrier,
            ExecutionMode::SharedAsync,
            RunWorkflow::NotInWorkflow,
        );

        let handle = spans.open(&run);
        spans.close(run.key(), &handle, &BodyOutcome::Returned);
        spans.finish();

        let body = received.lock().expect("read received").clone();
        assert!(
            contains_bytes(&body, b"perennial.task.app.charge"),
            "the collector got no span when the child stopped: {} bytes",
            body.len()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shared_body_span_does_not_wait_for_the_collector_when_the_body_closes() {
        let (endpoint, _received) = spawn_collector(CollectorAnswer::HoldConnections).await;
        let spans = OtlpBodySpans::from_endpoint(&endpoint).expect("build the exporter");
        let carrier = BodyCarrier::NoCarrier;
        let run = body_run(
            &carrier,
            ExecutionMode::SharedAsync,
            RunWorkflow::NotInWorkflow,
        );

        let handle = spans.open(&run);
        let started = std::time::Instant::now();
        spans.close(run.key(), &handle, &BodyOutcome::Returned);

        assert!(
            started.elapsed() < STOP_FLUSH_BOUND,
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    #[should_panic(expected = "closed with no open span")]
    fn closing_a_body_that_was_never_opened_is_a_defect() {
        let (spans, _captured) = capturing_body_spans();
        let carrier = BodyCarrier::NoCarrier;
        let run = body_run(
            &carrier,
            ExecutionMode::SharedAsync,
            RunWorkflow::NotInWorkflow,
        );
        spans.close(run.key(), &tracing::Span::none(), &BodyOutcome::Returned);
    }

    #[test]
    #[should_panic(expected = "opened twice")]
    fn opening_one_attempt_twice_is_a_defect() {
        let (spans, _captured) = capturing_body_spans();
        let carrier = BodyCarrier::NoCarrier;
        let run = body_run(
            &carrier,
            ExecutionMode::SharedAsync,
            RunWorkflow::NotInWorkflow,
        );
        let _first = spans.open(&run);
        let _second = spans.open(&run);
    }

    /// The one span that the maker makes for `attempt`.
    fn span_made_for(attempt: &EndedAttempt<'_>) -> SpanData {
        let exporter = CapturingExporter::default();
        let captured = Arc::clone(&exporter.spans);
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .build();
        let maker = OtlpEndedSpanMaker::from_provider(provider);
        maker.make(attempt);
        maker.force_flush().expect("flush");
        let mut spans = captured.lock().expect("lock spans");
        assert_eq!(spans.len(), 1);
        spans.remove(0)
    }

    fn attribute_keys(span: &SpanData) -> Vec<String> {
        span.attributes
            .iter()
            .map(|kv| kv.key.as_str().to_owned())
            .collect()
    }

    fn times() -> (DateTime<Utc>, DateTime<Utc>) {
        (
            DateTime::from_timestamp(1_700_000_000, 0).expect("start"),
            DateTime::from_timestamp(1_700_000_005, 0).expect("end"),
        )
    }

    #[test]
    fn each_worker_end_makes_one_consumer_span_with_its_error_status_and_no_links() {
        let carrier = sample_carrier();
        let (started_at, ended_at) = times();
        for (seat_end, error_code) in [
            (
                SeatEndCode::TimeLimitAloneInOwnCode,
                BuiltInCode::TaskTimeout,
            ),
            (
                SeatEndCode::CrashedAloneInFreshChildProcess,
                BuiltInCode::AttemptCrashedItsChildProcess,
            ),
            (
                SeatEndCode::BlockedSharedEventLoop,
                BuiltInCode::TaskBlockedEventLoop,
            ),
            (
                SeatEndCode::KilledAsNeighbourOfBlockedLoop,
                BuiltInCode::NeighbourBlockedLoop,
            ),
            (SeatEndCode::StuckChildKilled, BuiltInCode::TaskStuck),
        ] {
            let attempt = EndedAttempt {
                seat_end,
                error_code,
                ..sample_attempt(&carrier, started_at, ended_at, RunWorkflow::NotInWorkflow)
            };
            let span = span_made_for(&attempt);
            assert_eq!(span.span_kind, SpanKind::Consumer, "{error_code:?}");
            assert_eq!(
                span.status,
                Status::error(error_code.as_str().to_owned()),
                "{error_code:?}"
            );
            assert!(span.links.links.is_empty(), "{error_code:?}");
            assert_eq!(span.start_time, SystemTime::from(started_at));
            assert_eq!(span.end_time, SystemTime::from(ended_at));
            let seat_end_attribute = span
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "perennial.seat_end")
                .map(|kv| kv.value.as_str().into_owned());
            assert_eq!(seat_end_attribute.as_deref(), Some(seat_end.as_str()));
        }
    }

    #[test]
    fn a_task_with_no_carrier_gets_a_root_span() {
        let (started_at, ended_at) = times();
        let carrier = BodyCarrier::NoCarrier;
        let attempt = sample_attempt(&carrier, started_at, ended_at, RunWorkflow::NotInWorkflow);
        let span = span_made_for(&attempt);
        assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
    }

    #[test]
    fn an_ended_attempt_of_a_task_outside_a_workflow_gives_no_workflow_attribute() {
        let carrier = sample_carrier();
        let (started_at, ended_at) = times();
        let attempt = sample_attempt(&carrier, started_at, ended_at, RunWorkflow::NotInWorkflow);
        let keys = attribute_keys(&span_made_for(&attempt));
        assert!(
            keys.iter()
                .all(|key| !key.starts_with("perennial.workflow")),
            "{keys:?}"
        );
    }

    fn carrier_of(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn a_carrier_with_an_upper_case_key_gives_the_span_of_its_traceparent() {
        let carrier = BodyCarrier::Carrier(carrier_of(&[(
            "TRACEPARENT",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )]));
        let (started_at, ended_at) = times();
        let attempt = sample_attempt(&carrier, started_at, ended_at, RunWorkflow::NotInWorkflow);
        let span = span_made_for(&attempt);
        assert_eq!(
            span.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(span.parent_span_id.to_string(), "00f067aa0ba902b7");
    }

    #[test]
    fn a_key_as_written_is_read_before_a_key_that_differs_by_ascii_case() {
        let map = carrier_of(&[("TRACEPARENT", "upper"), ("traceparent", "lower")]);
        let extractor = MapExtractor(&map);
        assert_eq!(extractor.get("traceparent"), Some("lower"));
        assert_eq!(extractor.get("TRACEPARENT"), Some("upper"));
    }

    #[test]
    fn a_key_that_differs_only_in_ascii_case_is_read() {
        let map = carrier_of(&[("TraceState", "vendor=1")]);
        assert_eq!(MapExtractor(&map).get("tracestate"), Some("vendor=1"));
    }

    #[test]
    fn a_key_that_is_not_in_the_carrier_reads_as_none() {
        let map = carrier_of(&[("traceparent", "x")]);
        assert_eq!(MapExtractor(&map).get("tracestate"), None);
    }

    #[test]
    fn case_is_folded_for_ascii_only() {
        let map = carrier_of(&[("\u{c4}", "capital a with diaeresis")]);
        let extractor = MapExtractor(&map);
        assert_eq!(extractor.get("\u{e4}"), None);
        assert_eq!(extractor.get("\u{c4}"), Some("capital a with diaeresis"));
    }

    #[test]
    fn the_keys_of_the_extractor_are_the_stored_keys() {
        let map = carrier_of(&[("traceparent", "x"), ("TraceState", "y")]);
        assert_eq!(MapExtractor(&map).keys(), ["TraceState", "traceparent"]);
    }

    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("buf lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
