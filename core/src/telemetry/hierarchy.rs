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
    #[cfg(any(test, feature = "test-support"))]
    perennial_core_model::model_test_support::shared_process::assert_no_test_shares_the_process(
        "a span sink",
    );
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
    #[cfg(any(test, feature = "test-support"))]
    perennial_core_model::model_test_support::shared_process::assert_no_test_shares_the_process(
        "a span sink",
    );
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
#[cfg(any(test, feature = "test-support"))]
pub fn installed_endpoint() -> Option<String> {
    INSTALLED_ENDPOINT
        .get()
        .and_then(|endpoint| endpoint.lock().ok().and_then(|guard| guard.clone()))
}

#[cfg(any(test, feature = "test-support"))]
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

#[cfg(any(test, feature = "test-support"))]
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
