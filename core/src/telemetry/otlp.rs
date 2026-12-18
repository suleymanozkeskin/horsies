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
use std::sync::mpsc;
use std::sync::Mutex;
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
use crate::worker::executor::child_host::{
    BodyCarrier, BodyOutcome, BodyRun, BodyRunKey, BodySpans, EndedAttempt, EndedSpanMaker,
    RunWorkflow,
};

/// Default OpenTelemetry service name for exported worker-ended spans.
const SERVICE_NAME: &str = "horsies";

/// Instrumentation scope name for worker-ended attempt spans.
const TRACER_SCOPE: &str = "horsies.worker";

/// How long an isolated child waits for the export of the span of its attempt
/// before it reports the end. An isolated child serves one attempt and the
/// worker replaces it, so its span waits in the batch of the exporter and the
/// child could be killed before it left. The wait is bounded because an
/// unreachable collector must not delay the end of a task.
const ISOLATED_FLUSH_BOUND: Duration = Duration::from_secs(2);

/// How long a child waits for the export of its last spans when it stops.
/// Bounded for the same reason as [`ISOLATED_FLUSH_BOUND`].
const STOP_FLUSH_BOUND: Duration = Duration::from_secs(2);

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
        let span_name = format!("horsies.task.{}", attempt.task_name);
        let builder = tracer
            .span_builder(span_name)
            .with_kind(SpanKind::Consumer)
            .with_start_time(SystemTime::from(attempt.started_at))
            .with_attributes(attempt_attributes(attempt));
        let mut span = tracer.build_with_context(builder, &parent_cx);
        span.set_status(Status::error(attempt.error_code.as_str()));
        let span_cx = span.span_context().clone();
        tracing::debug!(
            task_run_id = %attempt.task_id,
            attempt = attempt.attempt.get(),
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
    attrs.push(KeyValue::new("horsies.seat_end", attempt.seat_end.as_str()));
    attrs.push(KeyValue::new("error.type", attempt.error_code.as_str()));
    attrs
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
        KeyValue::new("horsies.task.id", facts.task_id.to_string()),
        KeyValue::new("horsies.task.name", facts.task_name.to_owned()),
        KeyValue::new("horsies.queue.name", facts.queue_name.to_owned()),
        KeyValue::new("horsies.attempt", i64::from(facts.attempt)),
        KeyValue::new("horsies.worker.id", facts.worker_id.to_owned()),
        KeyValue::new("horsies.execution", facts.execution.as_str()),
    ];
    match facts.workflow {
        RunWorkflow::InWorkflow {
            workflow_id,
            node_index,
            root_workflow_id,
        } => {
            attrs.push(KeyValue::new(
                "horsies.workflow.id",
                workflow_id.to_string(),
            ));
            attrs.push(KeyValue::new(
                "horsies.workflow.node_index",
                i64::from(node_index.as_i32()),
            ));
            attrs.push(KeyValue::new(
                "horsies.workflow.root_id",
                root_workflow_id.to_string(),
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
pub struct OtlpBodySpans {
    maker: OtlpEndedSpanMaker,
    open: Mutex<HashMap<BodyRunKey, OpenAttemptSpan>>,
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
        }
    }

    /// Wraps an already-configured [`SdkTracerProvider`].
    pub fn from_provider(provider: SdkTracerProvider) -> Self {
        Self::from_maker(OtlpEndedSpanMaker::from_provider(provider))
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

/// How a body ended, for its span.
struct EndedBody {
    /// The value of `horsies.attempt.end`.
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
            .span_builder(format!("horsies.task.{}", run.task_name))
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
        let replaced = self.open.lock().expect("the open span lock is not poisoned").insert(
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
        let Some(OpenAttemptSpan { mut span, execution }) = open else {
            panic!(
                "the body of attempt {} of task {} closed with no open span",
                run.attempt.get(),
                run.task_id,
            );
        };
        let ended = ended_body_of(end);
        span.set_attribute(KeyValue::new("horsies.attempt.end", ended.end));
        if let Some(error_type) = ended.error_type {
            span.set_status(Status::error(error_type.clone()));
            span.set_attribute(KeyValue::new("error.type", error_type));
        }
        span.end();
        match execution {
            ExecutionMode::Isolated => self.flush_within(ISOLATED_FLUSH_BOUND),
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
    use opentelemetry::trace::Status;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tracing::Level;
    use uuid::Uuid;

    use super::*;
    use crate::catalog::{BuiltInCode, SeatEndCode};
    use crate::core::task::ExecutionMode;
    use crate::events::AttemptNumber;
    use crate::telemetry::logs::{LogFormat, LogSubscriber};
    use crate::worker::executor::child_host::WorkflowNodeIndex;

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
        workflow: EndedWorkflow,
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
            EndedWorkflow::Known(RunWorkflow::InWorkflow {
                workflow_id,
                node_index: WorkflowNodeIndex::try_from(3).expect("node 3"),
                root_workflow_id: root_id,
            }),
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
        assert_eq!(span.name, "horsies.task.app.charge");
        assert_eq!(
            span.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(span.parent_span_id.to_string(), "00f067aa0ba902b7");
        assert_eq!(span.start_time, SystemTime::from(started_at));
        assert_eq!(span.end_time, SystemTime::from(ended_at));
        assert_eq!(span.status, Status::error("TASK_TIMEOUT"));
        let attr = |key: &str| {
            span.attributes
                .iter()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| kv.value.as_str().into_owned())
        };
        assert_eq!(attr("horsies.task.name").as_deref(), Some("app.charge"));
        assert_eq!(attr("horsies.queue.name").as_deref(), Some("payments"));
        assert_eq!(attr("horsies.attempt").as_deref(), Some("2"));
        assert_eq!(attr("horsies.worker.id").as_deref(), Some("worker-7"));
        assert_eq!(attr("horsies.execution").as_deref(), Some("ISOLATED"));
        assert_eq!(attr("error.type").as_deref(), Some("TASK_TIMEOUT"));
        assert_eq!(
            attr("horsies.workflow.id").as_deref(),
            Some(workflow_id.to_string().as_str())
        );
        assert_eq!(attr("horsies.workflow.node_index").as_deref(), Some("3"));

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
        let attempt = sample_attempt(
            &carrier,
            started_at,
            ended_at,
            EndedWorkflow::WorkflowNotKnown,
        );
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
            raw.windows(b"horsies.task.app.charge".len())
                .any(|w| w == b"horsies.task.app.charge"),
            "OTLP protobuf payload must contain span name"
        );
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
