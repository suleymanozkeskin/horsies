//! Workflow trace hierarchy spans: run, wake-up, step and wait spans, and
//! signal span events.
//!
//! The rows of a run carry fixed span facts: a 16-byte trace id, an 8-byte
//! span id and parent ids. A transaction that writes an end fact marks the
//! workflow run it watches. Before its `COMMIT` the transaction reads the
//! rows that it wrote; after the commit it builds and submits one span record
//! for each end fact, or logs and drops a record that does not build:
//!
//! - the run span (`perennial.workflow.<name>`), at the run end writer;
//! - each wake-up span (`perennial.wake_up.<name>`), at the wake-up end writer;
//! - each step span (`perennial.step.<kind>`) and wait span
//!   (`perennial.wait.<kind>`), at the step or wait end writer;
//! - the signal events accepted and consumed by the run and the signal event
//!   that resolved each wait.
//!
//! Span attributes and span events carry names, ids, codes and times only.
//! The signal event count is bounded by the OpenTelemetry span event limit
//! (128). Export never changes a run outcome.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, Utc};
use opentelemetry::trace::{Event, SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceState};
use opentelemetry::{InstrumentationScope, KeyValue, TraceId};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::{SpanData, SpanEvents, SpanLinks};
use uuid::Uuid;

use crate::telemetry::logs::{FieldForm, IdField};

pub(crate) mod commit;

/// The most span events one span carries. Source: the OpenTelemetry SDK
/// span limit default (`OTEL_SPAN_EVENT_COUNT_LIMIT` = 128).
pub const SPAN_EVENT_MAXIMUM: usize = 128;

/// The most span records that wait in the export queue.
pub const SPAN_QUEUE_CAPACITY: usize = 1_024;

/// How long a child waits for the export of its last spans when it stops. The
/// wait is bounded because an unreachable collector must not hold a child.
pub(crate) const STOP_FLUSH_BOUND: Duration = Duration::from_secs(2);

/// The longest a flush waits for queued spans to leave: the stop flush bound of the attempt span exporters.
const SPAN_FLUSH_BOUND: Duration = STOP_FLUSH_BOUND;

/// The attribute of an id on a span: `key` with the text form of the API of
/// the id (`wr_...`, `tr_...`, `wk_...`), made as the field of a log line is
/// made, so a span and a log line never differ. A value that is no id of
/// `field` keeps its own text, as it does on a line.
pub(crate) fn id_attribute(key: &'static str, field: IdField, id: &FieldForm) -> KeyValue {
    let text = field.api_text(id).unwrap_or_else(|| id.text());
    KeyValue::new(key, text)
}

/// One span event: a name, a time and attributes of ids, names, codes and
/// times only.
#[derive(Debug, Clone)]
pub struct SpanEvent {
    pub name: String,
    pub time: DateTime<Utc>,
    pub attributes: Vec<KeyValue>,
}

/// One finished span, complete in itself. It carries its own trace id and
/// span id, so a writer can make it from stored facts.
#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub trace_id: Uuid,
    pub span_id: i64,
    pub parent_span_id: i64,
    pub name: String,
    pub kind: SpanKind,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub status: Status,
    pub attributes: Vec<KeyValue>,
    pub events: Vec<SpanEvent>,
}

/// Where a process hands finished span records.
pub trait SpanSink: Send + Sync {
    fn submit(&self, spans: Vec<SpanRecord>);
    fn flush(&self);
}

static SINK: OnceLock<RwLock<Option<Arc<dyn SpanSink>>>> = OnceLock::new();
static INSTALLED_ENDPOINT: OnceLock<Mutex<Option<String>>> = OnceLock::new();

/// Installs the span sink of this process. A later install replaces it.
pub fn set_span_sink(sink: Arc<dyn SpanSink>) {
    #[cfg(test)]
    crate::test_support::own_process::assert_no_test_shares_the_process("a span sink");
    let guard = SINK.get_or_init(|| RwLock::new(None));
    *guard.write().expect("span sink lock") = Some(sink);
    let endpoint = INSTALLED_ENDPOINT.get_or_init(|| Mutex::new(None));
    *endpoint.lock().unwrap_or_else(PoisonError::into_inner) = None;
}

/// Whether a span sink is installed in this process.
pub fn has_sink() -> bool {
    SINK.get()
        .and_then(|guard| guard.read().ok().map(|sink| sink.is_some()))
        .unwrap_or(false)
}

/// Hands `spans` to the process sink, when one is installed.
pub fn submit(spans: Vec<SpanRecord>) {
    if spans.is_empty() {
        return;
    }
    let Some(guard) = SINK.get() else {
        return;
    };
    let sink = guard.read().ok().and_then(|sink| sink.clone());
    if let Some(sink) = sink {
        sink.submit(spans);
    }
}

/// Flushes the process sink, when one is installed. The flush waits at most
/// [`SPAN_FLUSH_BOUND`] for a queued batch.
pub fn flush() {
    let Some(guard) = SINK.get() else {
        return;
    };
    let sink = guard.read().ok().and_then(|sink| sink.clone());
    if let Some(sink) = sink {
        sink.flush();
    }
}

/// The pure W3C `traceparent` carrier text of a span. Used by the protocol
/// and by a task or child row that stores a step span as its parent.
pub fn span_carrier(trace_id: Uuid, span_id: i64) -> String {
    format!(
        "{{\"traceparent\":\"00-{}-{:016x}-01\"}}",
        trace_id.simple(),
        span_id as u64
    )
}

/// The canonical parent span id in a stored carrier text, when the carrier
/// has a W3C `traceparent` for `trace_id`. Pure.
pub fn parent_span_of_carrier(carrier: Option<&str>, trace_id: Uuid) -> i64 {
    let Some(carrier) = carrier else {
        return 0;
    };
    let Ok(map) = serde_json::from_str::<BTreeMap<String, String>>(carrier) else {
        return 0;
    };
    let Some(value) = map
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("traceparent"))
        .map(|(_, value)| value.as_str())
    else {
        return 0;
    };
    let mut parts = value.split('-');
    let (Some(_version), Some(trace), Some(span), Some(_flags)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return 0;
    };
    if trace_id.simple().to_string() != trace.to_ascii_lowercase() {
        return 0;
    }
    if span.len() != 16 {
        return 0;
    }
    let Ok(raw) = u64::from_str_radix(span, 16) else {
        return 0;
    };
    if raw == 0 {
        0
    } else {
        raw as i64
    }
}

struct QueueState {
    records: Vec<SpanData>,
    exporting: bool,
    dead: bool,
}

struct SpanQueue {
    state: Mutex<QueueState>,
    wake: Condvar,
    done: Condvar,
}

impl SpanQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new(QueueState {
                records: Vec::new(),
                exporting: false,
                dead: false,
            }),
            wake: Condvar::new(),
            done: Condvar::new(),
        }
    }
}

struct OtlpSink {
    queue: Arc<SpanQueue>,
    dropped: AtomicU64,
    logged: AtomicBool,
}

impl SpanSink for OtlpSink {
    fn submit(&self, spans: Vec<SpanRecord>) {
        let mut pushed = false;
        let mut dropped = false;
        {
            let mut state = self
                .queue
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if state.dead {
                return;
            }
            for span in spans {
                if state.records.len() >= SPAN_QUEUE_CAPACITY {
                    let _count = self.dropped.fetch_add(1, Ordering::Relaxed);
                    dropped = true;
                } else {
                    state.records.push(to_span_data(span));
                    pushed = true;
                }
            }
        }
        if pushed {
            self.queue.wake.notify_one();
        }
        if dropped && !self.logged.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "the span queue is full; a span record is dropped. Later drops are not logged."
            );
        }
    }

    fn flush(&self) {
        let deadline = Instant::now() + SPAN_FLUSH_BOUND;
        let mut state = self
            .queue
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            if state.dead {
                return;
            }
            if state.records.is_empty() && !state.exporting {
                return;
            }
            let now = Instant::now();
            if now >= deadline {
                return;
            }
            let wait_for = deadline.saturating_duration_since(now);
            let (next, timeout) = self
                .queue
                .done
                .wait_timeout(state, wait_for)
                .unwrap_or_else(PoisonError::into_inner);
            state = next;
            if timeout.timed_out() {
                return;
            }
        }
    }
}

fn mark_queue_dead(queue: &SpanQueue) {
    let mut state = queue.state.lock().unwrap_or_else(PoisonError::into_inner);
    state.dead = true;
    queue.done.notify_all();
    queue.wake.notify_all();
}

fn take_batch(queue: &SpanQueue) -> Option<Vec<SpanData>> {
    let mut state = queue.state.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        if state.dead {
            return None;
        }
        if !state.records.is_empty() {
            let batch = std::mem::take(&mut state.records);
            state.exporting = true;
            return Some(batch);
        }
        state = queue
            .wake
            .wait(state)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

fn finish_batch(queue: &SpanQueue) {
    let mut state = queue.state.lock().unwrap_or_else(PoisonError::into_inner);
    state.exporting = false;
    queue.done.notify_all();
}

fn to_span_data(record: SpanRecord) -> SpanData {
    let trace_id = TraceId::from_bytes(*record.trace_id.as_bytes());
    let span_id = SpanId::from_bytes((record.span_id as u64).to_be_bytes());
    let parent_span_id = match record.parent_span_id {
        0 => SpanId::INVALID,
        parent => SpanId::from_bytes((parent as u64).to_be_bytes()),
    };
    let span_context = SpanContext::new(
        trace_id,
        span_id,
        TraceFlags::SAMPLED,
        false,
        TraceState::default(),
    );
    let mut events = SpanEvents::default();
    events.events = record
        .events
        .into_iter()
        .map(|event| {
            Event::new(
                event.name,
                SystemTime::from(event.time),
                event.attributes,
                0,
            )
        })
        .collect();
    let mut links = SpanLinks::default();
    links.links.clear();
    SpanData {
        span_context,
        parent_span_id,
        parent_span_is_remote: record.parent_span_id != 0,
        span_kind: record.kind,
        name: record.name.into(),
        start_time: SystemTime::from(record.start),
        end_time: SystemTime::from(record.end),
        attributes: record.attributes,
        dropped_attributes_count: 0,
        events,
        links,
        status: record.status,
        instrumentation_scope: InstrumentationScope::builder("perennial.worker").build(),
    }
}

/// Installs an OTLP/HTTP binary protobuf sink for `endpoint`. A background
/// thread sends queued span records in batches; the queue is bounded in span
/// records and a full queue drops a record and logs it. An install with the
/// same endpoint in this process does nothing.
pub fn install_otlp_sink(endpoint: String) {
    #[cfg(test)]
    crate::test_support::own_process::assert_no_test_shares_the_process("a span sink");
    {
        let installed = INSTALLED_ENDPOINT.get_or_init(|| Mutex::new(None));
        let guard = installed.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.as_deref() == Some(endpoint.as_str()) && has_sink() {
            return;
        }
    }
    let queue = Arc::new(SpanQueue::new());
    let sink = Arc::new(OtlpSink {
        queue: Arc::clone(&queue),
        dropped: AtomicU64::new(0),
        logged: AtomicBool::new(false),
    });
    let worker_queue = Arc::clone(&queue);
    let installed_endpoint = endpoint.clone();
    let spawned = std::thread::Builder::new()
        .name("perennial-span-export".to_owned())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    tracing::warn!("span export runtime failed: {error}");
                    mark_queue_dead(&worker_queue);
                    return;
                }
            };
            let mut exporter = match SpanExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(&endpoint)
                .build()
            {
                Ok(exporter) => exporter,
                Err(error) => {
                    tracing::warn!("span export exporter failed: {error}");
                    mark_queue_dead(&worker_queue);
                    return;
                }
            };
            let resource = opentelemetry_sdk::Resource::builder()
                .with_service_name("perennial")
                .build();
            opentelemetry_sdk::trace::SpanExporter::set_resource(&mut exporter, &resource);
            let mut logged = false;
            while let Some(batch) = take_batch(&worker_queue) {
                let outcome = runtime.block_on(opentelemetry_sdk::trace::SpanExporter::export(
                    &exporter, batch,
                ));
                if let Err(error) = outcome {
                    if !logged {
                        tracing::warn!("span export failed: {error}");
                        logged = true;
                    }
                }
                finish_batch(&worker_queue);
            }
        });
    if spawned.is_err() {
        return;
    }
    {
        let guard = SINK.get_or_init(|| RwLock::new(None));
        *guard.write().expect("span sink lock") = Some(sink);
        let installed = INSTALLED_ENDPOINT.get_or_init(|| Mutex::new(None));
        *installed.lock().unwrap_or_else(PoisonError::into_inner) = Some(installed_endpoint);
    }
}

/// Installs a capturing sink in memory for tests. Returns the shared span
/// vector.
#[cfg(test)]
pub fn installed_endpoint() -> Option<String> {
    INSTALLED_ENDPOINT
        .get()
        .and_then(|endpoint| endpoint.lock().ok().and_then(|guard| guard.clone()))
}

#[cfg(test)]
pub fn capture_into() -> Arc<Mutex<Vec<SpanRecord>>> {
    struct Capture(Arc<Mutex<Vec<SpanRecord>>>);
    impl SpanSink for Capture {
        fn submit(&self, spans: Vec<SpanRecord>) {
            self.0.lock().expect("capture lock").extend(spans);
        }
        fn flush(&self) {}
    }
    let captured = Arc::new(Mutex::new(Vec::new()));
    set_span_sink(Arc::new(Capture(Arc::clone(&captured))));
    captured
}

#[cfg(test)]
fn spawn_test_sink<F>(mut export: F) -> (Arc<OtlpSink>, Arc<SpanQueue>)
where
    F: FnMut(Vec<SpanData>) + Send + 'static,
{
    let queue = Arc::new(SpanQueue::new());
    let sink = Arc::new(OtlpSink {
        queue: Arc::clone(&queue),
        dropped: AtomicU64::new(0),
        logged: AtomicBool::new(false),
    });
    let worker_queue = Arc::clone(&queue);
    let _spawned = std::thread::Builder::new()
        .name("perennial-span-export-test".to_owned())
        .spawn(move || {
            while let Some(batch) = take_batch(&worker_queue) {
                export(batch);
                finish_batch(&worker_queue);
            }
        });
    (sink, queue)
}

/// The tests that install a span sink run in a process of their own: the sink is one for the whole
/// process, and with it each transaction of a run reads the facts of its spans, also in a test beside.
#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    use crate::broker::core_rows::StatementLog;
    use crate::broker::registries::WorkflowForm;
    use crate::broker::workflow_reads::WorkflowRunLocation;
    use crate::catalog::SeatEndCode;
    use crate::core::history::identity::uuid7::mint_workflow_id;
    use crate::telemetry::logs::{LogFormat, LogSubscriber};
    use crate::telemetry::logs_tests::SharedBuffer;
    use crate::test_support::own_process::OwnProcess;
    use crate::workflow_engine::durable::{
        run_durable_wake_up, DurableBodyResult, DurableRunOptions, DurableTurnOutcome,
    };
    use crate::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
        GraphTaskNodeSpec, GraphTimerTarget,
    };
    use crate::workflow_engine::port_tests::support::{
        GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
    };
    use crate::workflow_engine::signals::{
        prepare_signal, send_signal, MatchKeyRule, SignalDedup, SignalMatchKey, SignalSendAnswer,
        SignalSendRequest, SignalSender, WaitMatchKey,
    };
    use crate::workflow_engine::steps::{execute_graph_wake_up, GraphWakeUpOutcome};
    use crate::workflow_engine::wake_up::{
        record_wake_up_crash_or_quarantine, StepsRecorded, WakeUpCrashRecordRequest,
        WakeUpFailureKind, WakeUpReleaseOutcome,
    };

    const OWN_PROCESS: OwnProcess = OwnProcess::of_module("telemetry::hierarchy::tests", "hs_");

    #[test]
    fn the_tests_with_a_span_sink_run_in_a_process_of_their_own() {
        OWN_PROCESS.run_module();
    }

    fn attribute_of(span: &SpanRecord, key: &str) -> Option<String> {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    }

    fn event_attribute_of(event: &SpanEvent, key: &str) -> Option<String> {
        event
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    }

    /// The spans of `captured` that belong to `trace`. The span sink is one
    /// per process: the spans of the runs of tests that run at the same time
    /// reach it too, so a test reads the trace of its own run only.
    fn spans_of_trace(captured: &Mutex<Vec<SpanRecord>>, trace: Uuid) -> Vec<SpanRecord> {
        captured
            .lock()
            .expect("capture")
            .iter()
            .filter(|span| span.trace_id == trace)
            .cloned()
            .collect()
    }

    /// The trace of the run `run` of `harness`.
    async fn trace_of_run(harness: &GraphTestHarness, run: Uuid) -> Uuid {
        harness
            .db
            .client()
            .query_one(
                "SELECT run_trace_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row")
            .get(0)
    }

    fn assert_no_sentinel_in_spans(spans: &[SpanRecord], sentinels: &[&str]) {
        for span in spans {
            for sentinel in sentinels {
                for kv in &span.attributes {
                    let text = format!("{kv:?}");
                    assert!(
                        !text.contains(sentinel),
                        "span attribute carries {sentinel}: {text}"
                    );
                }
                for event in &span.events {
                    assert!(
                        !event.name.contains(sentinel),
                        "event name carries {sentinel}"
                    );
                    for kv in &event.attributes {
                        let text = format!("{kv:?}");
                        assert!(
                            !text.contains(sentinel),
                            "event attribute carries {sentinel}: {text}"
                        );
                    }
                }
            }
        }
    }

    fn signal_wait_graph(
        harness: &mut GraphTestHarness,
        workflow: &str,
        signal_name: &str,
        match_key: Option<&str>,
    ) {
        let signal_name = signal_name.to_owned();
        let match_key_rule = match match_key {
            Some(_) => MatchKeyRule::Required,
            None => MatchKeyRule::NotTaken,
        };
        let match_key = match_key.map_or(WaitMatchKey::NotGiven, WaitMatchKey::of_text);
        harness.register_builder(workflow, 1, move |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::signal_wait(
                    1,
                    "wait",
                    GraphSignalWaitNodeSpec {
                        signal_name: signal_name.clone(),
                        match_key_rule,
                        match_key,
                        until: GraphTimerTarget::after_duration(std::time::Duration::from_secs(
                            3_600,
                        )),
                        publish_as: None,
                    },
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
    }

    async fn send_test_signal(
        harness: &GraphTestHarness,
        run: Uuid,
        workflow: &str,
        signal_name: &str,
        payload: &[u8],
        match_key: Option<&str>,
    ) -> i64 {
        let request = SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: harness.workflow_class_id,
            },
            expected: crate::workflow_engine::durable::expected_run::ExpectedWorkflowRun::named(
                workflow.to_owned(),
            ),
            signal_name: signal_name.to_owned(),
            payload: payload.to_vec(),
            match_key: match_key
                .map(|key| SignalMatchKey::Key(key.to_owned()))
                .unwrap_or(SignalMatchKey::NoKey),
            dedup: SignalDedup::ByRequestId,
            request_id: mint_workflow_id().expect("request id"),
        };
        let prepared = prepare_signal(request, SignalSender::Caller).expect("valid signal");
        let answer = send_signal(&harness.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("signal sent");
        match answer {
            SignalSendAnswer::Accepted { signal_seq, .. } => signal_seq,
            other => panic!("expected an accepted signal, got {other:?}"),
        }
    }

    fn one_task_graph(harness: &mut GraphTestHarness, workflow: &str) {
        harness.register_builder(workflow, 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "echo",
                    GraphTaskNodeSpec::new("t.echo"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
    }

    #[tokio::test]
    #[serial]
    async fn queued_step_task_row_carrier_names_the_step_span_not_the_run() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        one_task_graph(&mut harness, "wf.main");
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 50).await;

        let client = harness.db.client();
        let run_row = client
            .query_one(
                "SELECT run_trace_id, run_span_id, trace_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row");
        let trace: Uuid = run_row.get(0);
        let run_span: i64 = run_row.get(1);
        let caller_trace: Option<Uuid> = run_row.get(2);
        assert!(caller_trace.is_none());
        let step_span: i64 = client
            .query_one(
                "SELECT span_id FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run],
            )
            .await
            .expect("step row")
            .get(0);
        let task_row = client
            .query_one(
                "SELECT trace_id, trace_carrier FROM perennial.perennial_task_runs \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("task row");
        assert_eq!(task_row.get::<_, Option<Uuid>>(0), Some(trace));
        let carrier: Option<String> = task_row.get(1);
        assert_eq!(parent_span_of_carrier(carrier.as_deref(), trace), step_span);
        assert_ne!(parent_span_of_carrier(carrier.as_deref(), trace), run_span);

        let spans = spans_of_trace(&captured, trace);
        let run_record = spans
            .iter()
            .find(|span| span.span_id == run_span)
            .expect("run span");
        assert_eq!(run_record.parent_span_id, 0);
        assert_eq!(run_record.trace_id, trace);
        let wake_ups: Vec<&SpanRecord> = spans
            .iter()
            .filter(|span| span.name.starts_with("perennial.wake_up."))
            .collect();
        assert!(!wake_ups.is_empty(), "no wake-up span");
        for wake_up in &wake_ups {
            assert_ne!(wake_up.span_id, 0);
            assert_eq!(wake_up.parent_span_id, run_span);
            assert_eq!(wake_up.trace_id, trace);
        }
        let step_record = spans
            .iter()
            .find(|span| span.span_id == step_span)
            .expect("step span");
        assert_eq!(step_record.name, "perennial.step.queued_task");
        assert_eq!(step_record.trace_id, trace);
        assert_eq!(
            attribute_of(step_record, "perennial.step.kind").as_deref(),
            Some("queued_task")
        );
        assert_eq!(
            attribute_of(step_record, "perennial.step.end").as_deref(),
            Some("succeeded")
        );
        assert!(matches!(step_record.status, Status::Unset));
        let opening = wake_ups
            .iter()
            .find(|span| span.span_id == step_record.parent_span_id)
            .expect("the step's opening wake-up span");
        assert_eq!(opening.parent_span_id, run_span);
    }

    #[tokio::test]
    #[serial]
    async fn child_run_span_is_under_the_parent_step_span() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        harness.register_builder("wf.main", 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::child(
                    1,
                    "call",
                    crate::workflow_engine::graph_runtime::GraphChildNodeSpec::new("wf.child"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
        one_task_graph(&mut harness, "wf.child");
        let parent = harness.start_graph("wf.main", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 80).await;
        let client = harness.db.client();
        let parent_row = client
            .query_one(
                "SELECT run_trace_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&parent],
            )
            .await
            .expect("parent run");
        let trace: Uuid = parent_row.get(0);
        let child: Uuid = client
            .query_one(
                "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
                &[&parent],
            )
            .await
            .expect("child run")
            .get(0);
        let child_row = client
            .query_one(
                "SELECT trace_id, trace_carrier, run_trace_id, run_span_id \
                 FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&child],
            )
            .await
            .expect("child row");
        let parent_step_span: i64 = client
            .query_one(
                "SELECT span_id FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&parent],
            )
            .await
            .expect("parent step")
            .get(0);
        assert_eq!(child_row.get::<_, Option<Uuid>>(0), Some(trace));
        assert_eq!(child_row.get::<_, Uuid>(2), trace);
        let carrier: Option<String> = child_row.get(1);
        assert_eq!(
            parent_span_of_carrier(carrier.as_deref(), trace),
            parent_step_span
        );
        let spans = captured.lock().expect("capture").clone();
        let child_span = spans
            .iter()
            .find(|span| span.span_id == child_row.get::<_, i64>(3))
            .expect("child run span");
        assert_eq!(child_span.trace_id, trace);
        assert_eq!(child_span.parent_span_id, parent_step_span);
    }

    #[tokio::test]
    #[serial]
    async fn a_run_with_no_caller_trace_gets_a_minted_trace_and_keeps_public_trace_id_empty() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let _captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        one_task_graph(&mut harness, "wf.main");
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let row = harness
            .db
            .client()
            .query_one(
                "SELECT trace_id, trace_carrier, run_trace_id, run_span_id \
                 FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row");
        assert_eq!(row.get::<_, Option<Uuid>>(0), None);
        assert_eq!(row.get::<_, Option<String>>(1), None);
        let trace: Uuid = row.get(2);
        assert_ne!(trace, Uuid::nil());
        assert_ne!(row.get::<_, i64>(3), 0);
        let state = harness.read_run(run, None).await;
        assert!(state.run.trace_id.is_none());
    }

    #[tokio::test]
    #[serial]
    async fn step_and_wait_spans_name_their_kind_and_end_code() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let cfg = HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 4));
        let mut harness = GraphTestHarness::new(cfg).await;
        signal_wait_graph(
            &mut harness,
            "wf.sig",
            "approval",
            Some("match-key-sentinel-7f3a"),
        );
        let run = harness.start_graph("wf.sig", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 10).await;
        let seq = send_test_signal(
            &harness,
            run,
            "wf.sig",
            "approval",
            b"\"payload-sentinel-7f3a\"",
            Some("match-key-sentinel-7f3a"),
        )
        .await;
        assert_eq!(seq, 1);
        let _ = harness.drive_until_quiescent(None, 10).await;

        let client = harness.db.client();
        let run_row = client
            .query_one(
                "SELECT run_trace_id, run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row");
        let trace: Uuid = run_row.get(0);
        let run_span_id: i64 = run_row.get(1);
        let step_row = client
            .query_one(
                "SELECT span_id, wake_up_span_id FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run],
            )
            .await
            .expect("step row");
        let wait_span_id: i64 = step_row.get(0);
        let opening_wake_up_span_id: i64 = step_row.get(1);
        let wake_ups = client
            .query(
                "SELECT wake_up_generation, span_id FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
                &[&run],
            )
            .await
            .expect("wake-up rows");
        assert_eq!(wake_ups.len(), 2, "two wake-ups: open wait, then consume");
        let first_wake_up_span_id: i64 = wake_ups[0].get(1);
        let second_wake_up_span_id: i64 = wake_ups[1].get(1);
        assert_eq!(opening_wake_up_span_id, first_wake_up_span_id);
        assert_ne!(first_wake_up_span_id, second_wake_up_span_id);

        let spans = spans_of_trace(&captured, trace);
        let run_span = spans
            .iter()
            .find(|span| span.span_id == run_span_id)
            .expect("run span");
        assert_eq!(run_span.name, "perennial.workflow.wf.sig");
        assert_eq!(run_span.trace_id, trace);
        assert_eq!(run_span.parent_span_id, 0);
        assert_eq!(run_span.events.len(), 2);
        assert_eq!(run_span.events[0].name, "perennial.signal.accepted");
        assert_eq!(
            event_attribute_of(&run_span.events[0], "perennial.signal.name").as_deref(),
            Some("approval")
        );
        assert_eq!(
            event_attribute_of(&run_span.events[0], "perennial.signal.seq").as_deref(),
            Some("1")
        );
        assert_eq!(
            event_attribute_of(&run_span.events[0], "perennial.signal.delivery").as_deref(),
            Some("delivered")
        );
        assert_eq!(run_span.events[1].name, "perennial.signal.consumed");
        assert_eq!(
            event_attribute_of(&run_span.events[1], "perennial.step.seq").as_deref(),
            Some("1")
        );

        let wait_span = spans
            .iter()
            .find(|span| span.span_id == wait_span_id)
            .expect("wait span");
        assert_eq!(wait_span.name, "perennial.wait.signal_wait");
        assert_eq!(wait_span.trace_id, trace);
        assert_eq!(wait_span.parent_span_id, first_wake_up_span_id);
        assert_ne!(wait_span.parent_span_id, second_wake_up_span_id);
        assert_eq!(
            attribute_of(wait_span, "perennial.wait.kind").as_deref(),
            Some("signal_wait")
        );
        assert_eq!(
            attribute_of(wait_span, "perennial.wait.outcome").as_deref(),
            Some("succeeded")
        );
        assert_eq!(wait_span.events.len(), 1);
        assert_eq!(wait_span.events[0].name, "perennial.signal.consumed");
        assert_eq!(
            event_attribute_of(&wait_span.events[0], "perennial.signal.name").as_deref(),
            Some("approval")
        );
        assert_eq!(
            event_attribute_of(&wait_span.events[0], "perennial.signal.seq").as_deref(),
            Some("1")
        );
        assert!(matches!(wait_span.status, Status::Unset));
        assert!(
            !spans
                .iter()
                .any(|span| span.name == "perennial.step.signal_wait"),
            "a wait has one wait span, not a step span plus a wait span"
        );
        assert_no_sentinel_in_spans(
            &spans,
            &["payload-sentinel-7f3a", "match-key-sentinel-7f3a"],
        );
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn signal_events_are_bounded_and_carry_no_payload() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let cfg = HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 300));
        let mut harness = GraphTestHarness::new(cfg).await;
        signal_wait_graph(&mut harness, "wf.sig", "approval", None);
        let run = harness.start_graph("wf.sig", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 10).await;
        for index in 0..70 {
            let payload = format!("\"payload-sentinel-7f3a-{index}\"");
            let seq = send_test_signal(
                &harness,
                run,
                "wf.sig",
                "approval",
                payload.as_bytes(),
                None,
            )
            .await;
            assert_eq!(seq, i64::from(index) + 1);
        }
        let buffer = SharedBuffer::default();
        let subscriber = LogSubscriber::new(LogFormat::Text, tracing::Level::INFO, buffer.clone());
        let _guard = tracing::subscriber::set_default(subscriber);
        let _ = harness.drive_until_quiescent(None, 10).await;
        drop(_guard);

        let client = harness.db.client();
        let run_span_id: i64 = client
            .query_one(
                "SELECT run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row")
            .get(0);
        let spans = captured.lock().expect("capture").clone();
        let run_span = spans
            .iter()
            .find(|span| span.span_id == run_span_id)
            .expect("run span");
        assert_eq!(run_span.events.len(), SPAN_EVENT_MAXIMUM);
        assert!(run_span
            .events
            .iter()
            .any(|event| event.name == "perennial.signal.accepted"));
        assert!(run_span
            .events
            .iter()
            .any(|event| event.name == "perennial.signal.consumed"));
        assert!(run_span
            .events
            .iter()
            .any(|event| event.name == "perennial.signal.not_consumed"));
        assert_eq!(
            buffer.text().matches("span event limit").count(),
            1,
            "one warning above the bound: {}",
            buffer.text()
        );
        assert_no_sentinel_in_spans(&spans, &["payload-sentinel-7f3a"]);
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn worker_ended_wake_up_span_ends_once() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        one_task_graph(&mut harness, "wf.main");
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let begun = harness.begin_next_wake_up_of("wf.main").await;
        let outcome = record_wake_up_crash_or_quarantine(
            &harness.pool,
            StatementLog::Off,
            &WakeUpCrashRecordRequest {
                workflow_run_id: run,
                retention_class_id: harness.workflow_class_id,
                worker_id: harness.ids.worker_id,
                claim_generation: begun.claim_generation,
                crash_limit: 1,
                failure: WakeUpFailureKind::UnblamedSeatEnd {
                    ended_how: SeatEndCode::WorkerLost,
                    exit: None,
                    steps_recorded: StepsRecorded::Known(0),
                    next_due_at: None,
                    next_route_id: None,
                },
            },
        )
        .await
        .expect("release the wake-up");
        assert_eq!(outcome, WakeUpReleaseOutcome::Released);
        let _ = harness.drive_until_quiescent(None, 20).await;
        let client = harness.db.client();

        let run_span_id: i64 = client
            .query_one(
                "SELECT run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row")
            .get(0);
        let wake_ups = client
            .query(
                "SELECT wake_up_generation, span_id, ended_how FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
                &[&run],
            )
            .await
            .expect("wake-up rows");
        assert!(wake_ups.len() >= 2);
        assert_eq!(wake_ups[0].get::<_, i16>(2), 10, "the worker-lost end fact");
        let spans = captured.lock().expect("capture").clone();
        assert_eq!(
            spans
                .iter()
                .filter(|span| span.span_id == run_span_id)
                .count(),
            1,
            "the run span is emitted once"
        );
        for (index, row) in wake_ups.iter().enumerate() {
            let span_id: i64 = row.get(1);
            let ended_how: i16 = row.get(2);
            let found: Vec<&SpanRecord> = spans
                .iter()
                .filter(|span| span.span_id == span_id)
                .collect();
            assert_eq!(found.len(), 1, "wake-up {index} has one span");
            let wake_up = found[0];
            assert_eq!(wake_up.parent_span_id, run_span_id);
            if ended_how == 10 {
                assert_eq!(
                    attribute_of(wake_up, "perennial.wake_up.end").as_deref(),
                    Some("worker_lost")
                );
                assert!(matches!(wake_up.status, Status::Error { .. }));
            }
        }
        harness.teardown().await;
    }

    fn sample_span() -> SpanRecord {
        let now = DateTime::from_timestamp(1_700_000_000, 0).expect("time");
        SpanRecord {
            trace_id: Uuid::from_u128(1),
            span_id: 1,
            parent_span_id: 0,
            name: "sample".to_owned(),
            kind: SpanKind::Internal,
            start: now,
            end: now,
            status: Status::Unset,
            attributes: Vec::new(),
            events: Vec::new(),
        }
    }

    async fn steal_queue_claim(harness: &GraphTestHarness, run: Uuid) {
        let client = harness.db.client();
        let generation: i64 = client
            .query_one(
                "SELECT nextval('perennial.perennial_claim_generation')",
                &[],
            )
            .await
            .expect("take a generation")
            .get(0);
        let changed = client
            .execute(
                "UPDATE perennial.perennial_wake_up_queue SET claim_generation = $2 \
                 WHERE workflow_run_id = $1 AND state = 2",
                &[&run, &generation],
            )
            .await
            .expect("change the queue claim");
        assert_eq!(changed, 1, "the queue entry is claimed");
    }

    #[tokio::test]
    #[serial]
    async fn a_lost_claim_graph_end_answers_lost_claim_with_a_sink_installed() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let _captured = capture_into();
        let cfg = HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph("wf.f1").with_signal("approval", 4));
        let mut harness = GraphTestHarness::new(cfg).await;
        signal_wait_graph(&mut harness, "wf.f1", "approval", None);
        let run = harness.start_graph("wf.f1", 1, b"{}").await;
        let _seq = send_test_signal(&harness, run, "wf.f1", "approval", b"\"x\"", None).await;
        let begun = harness.begin_next_wake_up_of("wf.f1").await;
        steal_queue_claim(&harness, run).await;
        let outcome = execute_graph_wake_up(
            &harness.pool,
            StatementLog::Off,
            None,
            &begun,
            &harness.builders,
            harness.wake_up_options.clone(),
            None,
        )
        .await
        .expect("the lost claim is an outcome, not an error");
        assert!(
            matches!(outcome, GraphWakeUpOutcome::LostClaim),
            "expected LostClaim, got {outcome:?}"
        );
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn a_lost_claim_durable_end_answers_lost_claim_with_a_sink_installed() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let _captured = capture_into();
        let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph("wf.f1_durable")
        });
        let harness = GraphTestHarness::new(cfg).await;
        let run = harness.start_graph("wf.f1_durable", 1, b"{}").await;
        let begun = harness.begin_next_wake_up_of("wf.f1_durable").await;
        steal_queue_claim(&harness, run).await;
        let report = run_durable_wake_up(
            Arc::clone(&harness.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(harness.db.url()),
            |_ctx| Box::pin(async { Ok(DurableBodyResult::Completed(b"null".to_vec())) }),
        )
        .await
        .expect("the lost claim is an outcome, not an error");
        assert_eq!(report.outcome, DurableTurnOutcome::LostClaim);
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn wake_up_and_step_spans_are_emitted_before_the_run_ends() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let cfg = HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph("wf.f3").with_signal("approval", 4));
        let mut harness = GraphTestHarness::new(cfg).await;
        harness.register_builder("wf.f3", 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![
                    GraphNodeSpec::task(1, "echo", GraphTaskNodeSpec::new("t.echo"), vec![]),
                    GraphNodeSpec::signal_wait(
                        2,
                        "wait",
                        GraphSignalWaitNodeSpec {
                            signal_name: "approval".to_owned(),
                            match_key_rule: crate::workflow_engine::signals::MatchKeyRule::NotTaken,
                            match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
                            until: GraphTimerTarget::after_duration(
                                std::time::Duration::from_secs(3_600),
                            ),
                            publish_as: None,
                        },
                        vec![GraphEdge::succeeded(1)],
                    ),
                ],
                end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
            })
        });
        let run = harness.start_graph("wf.f3", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 40).await;
        let state: i16 = harness
            .db
            .client()
            .query_one(
                "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row")
            .get(0);
        assert!((1..=6).contains(&state), "the run is open, state {state}");
        let spans = spans_of_trace(&captured, trace_of_run(&harness, run).await);
        assert!(
            !spans
                .iter()
                .any(|span| span.name.starts_with("perennial.workflow.")),
            "the run has not ended"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.name.starts_with("perennial.wake_up.")),
            "a wake-up span is present before run end"
        );
        let step_spans: Vec<&SpanRecord> = spans
            .iter()
            .filter(|span| span.name == "perennial.step.queued_task")
            .collect();
        assert_eq!(step_spans.len(), 1, "the ended task step has one span");
        assert_eq!(
            attribute_of(step_spans[0], "perennial.step.end").as_deref(),
            Some("succeeded")
        );
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn skipped_step_without_started_at_has_a_span_and_failed_steps_carry_error_type() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        harness.on_task("t.fail", |_| TaskHandlerOutcome::fail("USER_ERR", "boom"));
        harness.on_task("t.a", |_| TaskHandlerOutcome::ok_bytes(b"never"));
        harness.register_builder("wf.main", 1, |_| {
            Ok(GraphBlueprint {
                nodes: vec![
                    GraphNodeSpec::task(1, "bad", GraphTaskNodeSpec::new("t.fail"), vec![]),
                    GraphNodeSpec::task(
                        2,
                        "skipped",
                        GraphTaskNodeSpec::new("t.a"),
                        vec![GraphEdge::succeeded(1)],
                    ),
                ],
                end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
            })
        });
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 40).await;
        let skipped_started: Option<DateTime<Utc>> = harness
            .db
            .client()
            .query_one(
                "SELECT started_at FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 2",
                &[&run],
            )
            .await
            .expect("skipped step row")
            .get(0);
        assert!(
            skipped_started.is_none(),
            "the skipped step has no started_at"
        );
        let spans = spans_of_trace(&captured, trace_of_run(&harness, run).await);
        let run_span = spans
            .iter()
            .find(|span| span.name == "perennial.workflow.wf.main")
            .expect("run span");
        assert!(matches!(run_span.status, Status::Error { .. }));
        assert_eq!(
            attribute_of(run_span, "error.type").as_deref(),
            Some("failed")
        );
        let failed_step = spans
            .iter()
            .find(|span| attribute_of(span, "perennial.step.seq").as_deref() == Some("1"))
            .expect("failed step span");
        assert!(matches!(failed_step.status, Status::Error { .. }));
        assert_eq!(
            attribute_of(failed_step, "error.type").as_deref(),
            Some("failed")
        );
        let skipped: Vec<&SpanRecord> = spans
            .iter()
            .filter(|span| attribute_of(span, "perennial.step.seq").as_deref() == Some("2"))
            .collect();
        assert_eq!(skipped.len(), 1, "the skipped step has one span");
        assert_eq!(
            attribute_of(skipped[0], "perennial.step.end").as_deref(),
            Some("skipped")
        );
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn deadline_immediate_failure_with_no_started_at_has_a_step_span() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph("wf.late"));
        let mut harness = GraphTestHarness::new(cfg).await;
        harness.register_builder("wf.late", 1, |_| {
            let mut spec = GraphTaskNodeSpec::new("t.echo");
            spec.deadline = Some(crate::core::history::enqueue::TaskSendDeadline::At {
                instant: chrono::DateTime::from_timestamp(1, 0).expect("a past time"),
                scope: crate::core::task::DeadlineScope::BeforeFirstAttempt,
            });
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(1, "late", spec, vec![])],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
        let run = harness.start_graph("wf.late", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 10).await;
        let started: Option<DateTime<Utc>> = harness
            .db
            .client()
            .query_one(
                "SELECT started_at FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run],
            )
            .await
            .expect("step row")
            .get(0);
        assert!(started.is_none(), "the immediate failure has no started_at");
        let spans = spans_of_trace(&captured, trace_of_run(&harness, run).await);
        let step = spans
            .iter()
            .find(|span| span.name == "perennial.step.queued_task")
            .expect("the immediate failure step span");
        assert_eq!(
            attribute_of(step, "perennial.step.end").as_deref(),
            Some("failed")
        );
        assert!(matches!(step.status, Status::Error { .. }));
        assert_eq!(attribute_of(step, "error.type").as_deref(), Some("failed"));
        harness.teardown().await;
    }

    #[tokio::test]
    #[serial]
    async fn wait_span_events_are_capped_at_128_with_one_warning() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = capture_into();
        let cfg = HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 300));
        let mut harness = GraphTestHarness::new(cfg).await;
        signal_wait_graph(&mut harness, "wf.sig", "approval", None);
        let run = harness.start_graph("wf.sig", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 10).await;
        for index in 0..128 {
            let payload = format!("\"payload-{index}\"");
            let seq = send_test_signal(
                &harness,
                run,
                "wf.sig",
                "approval",
                payload.as_bytes(),
                None,
            )
            .await;
            assert_eq!(seq, i64::from(index) + 1);
        }
        harness
            .db
            .client()
            .execute(
                "UPDATE perennial.perennial_workflow_run_signals \
                 SET consumed_by_step_seq = 1 \
                 WHERE workflow_run_id = $1 AND retention_class_id = $2",
                &[&run, &harness.workflow_class_id],
            )
            .await
            .expect("seed 128 consumed signals of the wait step");
        let _ = send_test_signal(&harness, run, "wf.sig", "approval", b"\"resolving\"", None).await;
        let buffer = SharedBuffer::default();
        let subscriber = LogSubscriber::new(LogFormat::Text, tracing::Level::INFO, buffer.clone());
        let guard = tracing::subscriber::set_default(subscriber);
        let _ = harness.drive_until_quiescent(None, 20).await;
        drop(guard);
        let wait_span_id: i64 = harness
            .db
            .client()
            .query_one(
                "SELECT span_id FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run],
            )
            .await
            .expect("wait step row")
            .get(0);
        let spans = captured.lock().expect("capture").clone();
        let wait_span = spans
            .iter()
            .find(|span| span.span_id == wait_span_id)
            .expect("wait span");
        assert_eq!(wait_span.events.len(), SPAN_EVENT_MAXIMUM);
        assert_eq!(
            buffer
                .text()
                .matches("the wait step has more signal events than the span event limit")
                .count(),
            1,
            "one warning above the wait span bound: {}",
            buffer.text()
        );
        harness.teardown().await;
    }

    #[test]
    fn export_queue_is_bounded_in_span_records() {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (sink, queue) = spawn_test_sink(move |batch| {
            let _ = started_tx.send(batch.len());
            let _ = release_rx.recv();
        });
        sink.submit(vec![sample_span(); 10]);
        assert_eq!(started_rx.recv().expect("first batch starts"), 10);
        for _ in 0..SPAN_QUEUE_CAPACITY {
            sink.submit(vec![sample_span(); 10]);
        }
        let queued = queue.state.lock().expect("queue lock").records.len();
        assert_eq!(queued, SPAN_QUEUE_CAPACITY);
        let _ = release_tx.send(());
    }

    #[test]
    fn flush_sends_a_queued_batch_before_it_returns() {
        let exported = Arc::new(Mutex::new(Vec::new()));
        let reported = Arc::clone(&exported);
        let (sink, _queue) = spawn_test_sink(move |batch| {
            std::thread::sleep(Duration::from_millis(100));
            reported.lock().expect("exported").push(batch.len());
        });
        sink.submit(vec![sample_span()]);
        let started = Instant::now();
        sink.flush();
        assert_eq!(exported.lock().expect("exported").as_slice(), &[1]);
        assert!(
            started.elapsed() >= Duration::from_millis(80),
            "flush waited for the in-flight batch"
        );
    }

    #[test]
    fn flush_returns_after_its_bound_when_export_blocks() {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (sink, _queue) = spawn_test_sink(move |_batch| {
            let _ = gate_rx.recv();
        });
        sink.submit(vec![sample_span()]);
        let started = Instant::now();
        sink.flush();
        let elapsed = started.elapsed();
        assert!(
            elapsed >= SPAN_FLUSH_BOUND - Duration::from_millis(100),
            "flush waited up to its bound: {elapsed:?}"
        );
        assert!(
            elapsed < SPAN_FLUSH_BOUND + Duration::from_secs(1),
            "flush returned after its bound: {elapsed:?}"
        );
        let _ = gate_tx.send(());
    }

    #[test]
    fn span_carrier_is_the_canonical_w3c_traceparent_text() {
        let trace = Uuid::from_u128(0x0af7_6519_16cd_43dd_8448_eb21_1c80_319c);
        let carrier = span_carrier(trace, 0x00f0_67aa_0ba9_02b7_i64);
        assert_eq!(
            carrier,
            r#"{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01"}"#
        );
        assert_eq!(carrier.len(), 73);
    }

    #[test]
    fn parent_span_of_carrier_reads_the_w3c_parent_and_rejects_other_traces() {
        let trace = Uuid::from_u128(0x0af7_6519_16cd_43dd_8448_eb21_1c80_319c);
        let carrier = span_carrier(trace, 0x00f0_67aa_0ba9_02b7_i64);
        assert_eq!(
            parent_span_of_carrier(Some(&carrier), trace),
            0x00f0_67aa_0ba9_02b7_i64
        );
        let other = Uuid::from_u128(1);
        assert_eq!(parent_span_of_carrier(Some(&carrier), other), 0);
        assert_eq!(parent_span_of_carrier(None, trace), 0);
        assert_eq!(parent_span_of_carrier(Some("not json"), trace), 0);
    }
}
