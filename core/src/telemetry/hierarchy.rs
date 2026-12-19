//! Workflow trace hierarchy spans: run, wake-up, step and wait spans, and
//! signal span events.
//!
//! The rows of a run carry fixed span facts: a 16-byte trace id, an 8-byte
//! span id and parent ids. At the end of the run its run-end writer reads
//! those rows in the end transaction and builds one span record for each:
//!
//! - the run span (`horsies.workflow.<name>`), the root of the tree or a
//!   child of the caller span or the parent step span;
//! - each wake-up span (`horsies.wake_up.<name>`), a child of the run span;
//! - each step span (`horsies.step.<kind>`) and wait span
//!   (`horsies.wait.<kind>`), children of the wake-up span that opened them;
//! - the signal events accepted and consumed by the run and the signal event
//!   that resolved each wait.
//!
//! Span attributes and span events carry names, ids, codes and times only.
//! The signal event count is bounded by the OpenTelemetry span event limit
//! (128). Export never changes a run outcome.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::SystemTime;

use chrono::{DateTime, Utc};
use opentelemetry::trace::{Event, SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceState};
use opentelemetry::{InstrumentationScope, KeyValue, TraceId};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::{SpanData, SpanEvents, SpanLinks};
use uuid::Uuid;

use crate::broker::core_rows::{query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::db::{ParameterType, Transaction, WorkDeadline};

/// The most span events one span carries. Source: the OpenTelemetry SDK
/// span limit default (`OTEL_SPAN_EVENT_COUNT_LIMIT` = 128).
pub const SPAN_EVENT_MAXIMUM: usize = 128;

/// The most span records that wait in the export queue.
pub const SPAN_QUEUE_CAPACITY: usize = 1_024;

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

/// Installs the span sink of this process. A later install replaces it.
pub fn set_span_sink(sink: Arc<dyn SpanSink>) {
    let guard = SINK.get_or_init(|| RwLock::new(None));
    *guard.write().expect("span sink lock") = Some(sink);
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

/// Flushes the process sink, when one is installed.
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

struct OtlpSink {
    sender: SyncSender<Vec<SpanData>>,
    dropped: AtomicU64,
    logged: AtomicBool,
}

impl SpanSink for OtlpSink {
    fn submit(&self, spans: Vec<SpanRecord>) {
        let batch: Vec<SpanData> = spans.into_iter().map(to_span_data).collect();
        if self.sender.try_send(batch).is_err() {
            let _count = self.dropped.fetch_add(1, Ordering::Relaxed);
            if !self.logged.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    "the span queue is full; a span batch is dropped. Later drops are not logged."
                );
            }
        }
    }

    fn flush(&self) {
        // The export thread has a bounded backlog; the worker child flushes
        // its own spans with the existing stop bounds.
    }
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
        instrumentation_scope: InstrumentationScope::builder("horsies.worker").build(),
    }
}

/// Installs an OTLP/HTTP binary protobuf sink for `endpoint`. A background
/// thread sends the batches; a full queue drops a batch and logs it.
pub fn install_otlp_sink(endpoint: String) {
    let (sender, receiver) = sync_channel::<Vec<SpanData>>(SPAN_QUEUE_CAPACITY);
    let sink = Arc::new(OtlpSink {
        sender,
        dropped: AtomicU64::new(0),
        logged: AtomicBool::new(false),
    });
    set_span_sink(sink);
    let _ = std::thread::Builder::new()
        .name("horsies-span-export".to_owned())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    tracing::warn!("span export runtime failed: {error}");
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
                    return;
                }
            };
            let resource = opentelemetry_sdk::Resource::builder()
                .with_service_name("horsies")
                .build();
            opentelemetry_sdk::trace::SpanExporter::set_resource(&mut exporter, &resource);
            let mut logged = false;
            while let Ok(batch) = receiver.recv() {
                let outcome = runtime.block_on(opentelemetry_sdk::trace::SpanExporter::export(
                    &exporter, batch,
                ));
                if let Err(error) = outcome {
                    if !logged {
                        tracing::warn!("span export failed: {error}");
                        logged = true;
                    }
                }
            }
        });
}

/// Installs a capturing sink in memory for tests. Returns the shared span
/// vector.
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

const READ_RUN_SPAN: &str =
    "SELECT r.id, r.root_workflow_run_id, r.trace_carrier, r.run_trace_id, \
     r.run_span_id, r.started_at, r.ended_at, r.state, r.form, r.depth, r.origin, \
     r.workflow_version_id, w.name AS workflow_name \
     FROM horsies.horsies_workflow_runs r \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows w ON w.workflow_id = v.workflow_id \
     WHERE r.id = $1 AND r.retention_class_id = $2";

const READ_RUN_WAKE_UPS: &str =
    "SELECT span_id, wake_up_generation, began_at, ended_at, worker_id, \
     steps_recorded, ended_how FROM horsies.horsies_workflow_run_wake_ups \
     WHERE workflow_run_id = $1 AND retention_class_id = $2 ORDER BY wake_up_generation";

const READ_RUN_STEPS: &str = "SELECT span_id, wake_up_span_id, step_seq, kind, state, started_at, \
     ended_at, task_run_id, child_workflow_run_id FROM horsies.horsies_workflow_run_steps \
     WHERE workflow_run_id = $1 AND retention_class_id = $2 ORDER BY step_seq";

const READ_RUN_SIGNALS: &str = "SELECT s.signal_seq, s.signal_name_id, n.name, s.accept_answer, \
     s.consumed_by_step_seq, s.arrived_at FROM horsies.horsies_workflow_run_signals s \
     JOIN horsies.horsies_signal_names n ON n.signal_name_id = s.signal_name_id \
     WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 ORDER BY s.signal_seq LIMIT $3";

fn run_text(state: i16) -> &'static str {
    match state {
        7 => "completed",
        8 => "failed",
        9 => "cancelled",
        10 => "expired",
        _ => "open",
    }
}

fn step_text(state: i16) -> &'static str {
    match state {
        1 => "pending",
        2 => "ready",
        3 => "started",
        4 => "succeeded",
        5 => "failed",
        6 => "skipped",
        7 => "cancelled",
        8 => "released",
        _ => "unknown",
    }
}

fn step_kind_text(kind: i16) -> &'static str {
    match kind {
        1 => "queued_task",
        2 => "inline_task",
        3 => "database_task",
        4 => "child_workflow",
        5 => "sleep",
        6 => "signal_wait",
        7 => "command",
        8 => "publish",
        9 => "record",
        10 => "reply",
        11 => "read",
        12 => "signal_or_start",
        13 => "wait_first",
        14 => "wait_all",
        15 => "stop_steps",
        16 => "signal",
        17 => "join_node",
        18 => "send",
        19 => "start",
        _ => "unknown",
    }
}

fn is_wait_kind(kind: i16) -> bool {
    matches!(kind, 5 | 6 | 13 | 14 | 15)
}

fn wake_up_end_text(ended_how: i16) -> &'static str {
    match ended_how {
        1 => "suspended",
        2 => "re_armed",
        3 => "yielded",
        4 => "run_ended",
        5 => "quarantined",
        6 => "new_segment",
        7 => "stopped_at_drain",
        8 => "crashed_alone",
        9 => "time_limit_alone",
        10 => "worker_lost",
        11 => "lost_with_shared_child",
        12 => "neighbour_blocked_loop",
        13 => "held_event_loop",
        14 => "stuck",
        15 => "end_not_recorded",
        16 => "lost_in_reused_child",
        17 => "time_limit_shared",
        18 => "time_limit_database_call",
        21 => "neighbour_stuck",
        24 => "seat_lease_expired",
        25 => "seat_defect",
        _ => "unknown",
    }
}

fn wake_up_is_error(ended_how: i16) -> bool {
    !matches!(ended_how, 1 | 2 | 3 | 4 | 6)
}

fn get<T>(row: &crate::db::Row, name: &'static str) -> Result<T, BrokerError>
where
    T: for<'a> crate::db::FromSql<'a>,
{
    row.try_get(name).map_err(|cause| {
        BrokerError::HistoryReadContract(format!("hierarchy span read: column {name}: {cause}"))
    })
}

/// Builds the span records of the ended workflow run `run` from the rows of
/// the end transaction. Pure with respect to the database: reads only.
pub(crate) async fn build_run_spans_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Vec<SpanRecord>, BrokerError> {
    let run_id = run.workflow_run_id;
    let class = run.retention_class_id;
    let run_rows = query_unnamed_in(
        tx,
        log,
        "hierarchy_read_run",
        READ_RUN_SPAN,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run_id, &class],
        deadline,
    )
    .await?;
    let Some(run_row) = run_rows.first() else {
        return Ok(Vec::new());
    };
    let root_id: Uuid = get(run_row, "root_workflow_run_id")?;
    let trace_carrier: Option<String> = get(run_row, "trace_carrier")?;
    let trace_id: Uuid = get(run_row, "run_trace_id")?;
    let run_span_id: i64 = get(run_row, "run_span_id")?;
    let started_at: DateTime<Utc> = get(run_row, "started_at")?;
    let ended_at: DateTime<Utc> = get(run_row, "ended_at")?;
    let state: i16 = get(run_row, "state")?;
    let form: i16 = get(run_row, "form")?;
    let depth: i16 = get(run_row, "depth")?;
    let origin: i16 = get(run_row, "origin")?;
    let version_id: i32 = get(run_row, "workflow_version_id")?;
    let workflow_name: String = get(run_row, "workflow_name")?;

    let wake_rows = query_unnamed_in(
        tx,
        log,
        "hierarchy_read_wake_ups",
        READ_RUN_WAKE_UPS,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run_id, &class],
        deadline,
    )
    .await?;
    let step_rows = query_unnamed_in(
        tx,
        log,
        "hierarchy_read_steps",
        READ_RUN_STEPS,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run_id, &class],
        deadline,
    )
    .await?;
    let event_limit = i64::try_from(SPAN_EVENT_MAXIMUM + 1).unwrap_or(129);
    let signal_rows = query_unnamed_in(
        tx,
        log,
        "hierarchy_read_signals",
        READ_RUN_SIGNALS,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int8,
        ],
        &[&run_id, &class, &event_limit],
        deadline,
    )
    .await?;

    let mut spans = Vec::new();
    let run_end = run_text(state);
    let mut run_events = Vec::new();
    let mut step_events: HashMap<i32, Vec<SpanEvent>> = HashMap::new();
    let mut step_end_times: HashMap<i32, DateTime<Utc>> = HashMap::new();
    for row in &step_rows {
        let step_seq: i32 = get(row, "step_seq")?;
        let ended: Option<DateTime<Utc>> = get(row, "ended_at")?;
        if let Some(ended) = ended {
            step_end_times.insert(step_seq, ended);
        }
    }
    let mut events_dropped = false;
    let signals_truncated = signal_rows.len() > SPAN_EVENT_MAXIMUM;
    for row in &signal_rows {
        let signal_seq: i64 = get(row, "signal_seq")?;
        let signal_name: String = get(row, "name")?;
        let accept_answer: i16 = get(row, "accept_answer")?;
        let consumed_by: Option<i32> = get(row, "consumed_by_step_seq")?;
        let arrived_at: DateTime<Utc> = get(row, "arrived_at")?;
        let mut add = |event: SpanEvent| -> bool {
            if run_events.len() >= SPAN_EVENT_MAXIMUM {
                events_dropped = true;
                false
            } else {
                run_events.push(event);
                true
            }
        };
        let delivery = if accept_answer == 1 {
            "delivered"
        } else {
            "buffered"
        };
        add(SpanEvent {
            name: "horsies.signal.accepted".to_owned(),
            time: arrived_at,
            attributes: vec![
                KeyValue::new("horsies.signal.name", signal_name.clone()),
                KeyValue::new("horsies.signal.seq", signal_seq),
                KeyValue::new("horsies.signal.delivery", delivery.to_owned()),
            ],
        });
        if let Some(step_seq) = consumed_by {
            let end_time = step_end_times.get(&step_seq).copied().unwrap_or(ended_at);
            add(SpanEvent {
                name: "horsies.signal.consumed".to_owned(),
                time: end_time,
                attributes: vec![
                    KeyValue::new("horsies.signal.name", signal_name.clone()),
                    KeyValue::new("horsies.signal.seq", signal_seq),
                    KeyValue::new("horsies.step.seq", i64::from(step_seq)),
                ],
            });
        } else {
            add(SpanEvent {
                name: "horsies.signal.not_consumed".to_owned(),
                time: ended_at,
                attributes: vec![
                    KeyValue::new("horsies.signal.name", signal_name.clone()),
                    KeyValue::new("horsies.signal.seq", signal_seq),
                ],
            });
        }
    }
    if signals_truncated || events_dropped {
        tracing::warn!(
            workflow_run_id = %run_id,
            "the run has more signal events than the span event limit {SPAN_EVENT_MAXIMUM}; later events are left out of the span"
        );
    }
    for row in &signal_rows {
        let signal_seq: i64 = get(row, "signal_seq")?;
        let signal_name: String = get(row, "name")?;
        let consumed_by: Option<i32> = get(row, "consumed_by_step_seq")?;
        if let Some(step_seq) = consumed_by {
            let time = step_end_times.get(&step_seq).copied().unwrap_or(ended_at);
            step_events.entry(step_seq).or_default().push(SpanEvent {
                name: "horsies.signal.consumed".to_owned(),
                time,
                attributes: vec![
                    KeyValue::new("horsies.signal.name", signal_name),
                    KeyValue::new("horsies.signal.seq", signal_seq),
                    KeyValue::new("horsies.step.seq", i64::from(step_seq)),
                ],
            });
        }
    }

    // Run span.
    let run_parent = parent_span_of_carrier(trace_carrier.as_deref(), trace_id);
    let mut run_attrs = vec![
        KeyValue::new("horsies.workflow.id", run_id.to_string()),
        KeyValue::new("horsies.workflow.name", workflow_name.clone()),
        KeyValue::new(
            "horsies.workflow.form",
            if form == 1 { "graph" } else { "durable" }.to_owned(),
        ),
        KeyValue::new("horsies.workflow.version", i64::from(version_id)),
        KeyValue::new("horsies.workflow.root_id", root_id.to_string()),
        KeyValue::new("horsies.workflow.depth", i64::from(depth)),
        KeyValue::new("horsies.workflow.origin", i64::from(origin)),
        KeyValue::new("horsies.workflow.end", run_end.to_owned()),
    ];
    run_attrs.truncate(8);
    let run_status = match state {
        7 => Status::Unset,
        _ => Status::error(run_end.to_owned()),
    };
    spans.push(SpanRecord {
        trace_id,
        span_id: run_span_id,
        parent_span_id: run_parent,
        name: format!("horsies.workflow.{workflow_name}"),
        kind: SpanKind::Internal,
        start: started_at,
        end: ended_at,
        status: run_status,
        attributes: run_attrs,
        events: run_events,
    });

    // Wake-up spans.
    for row in &wake_rows {
        let span_id: i64 = get(row, "span_id")?;
        let generation: i64 = get(row, "wake_up_generation")?;
        let began: DateTime<Utc> = get(row, "began_at")?;
        let ended: DateTime<Utc> = get(row, "ended_at")?;
        let worker_id: i32 = get(row, "worker_id")?;
        let steps_recorded: i32 = get(row, "steps_recorded")?;
        let ended_how: i16 = get(row, "ended_how")?;
        let end_text = wake_up_end_text(ended_how);
        let status = if wake_up_is_error(ended_how) {
            Status::error(end_text.to_owned())
        } else {
            Status::Unset
        };
        spans.push(SpanRecord {
            trace_id,
            span_id,
            parent_span_id: run_span_id,
            name: format!("horsies.wake_up.{workflow_name}"),
            kind: SpanKind::Internal,
            start: began,
            end: ended,
            status,
            attributes: vec![
                KeyValue::new("horsies.workflow.id", run_id.to_string()),
                KeyValue::new("horsies.workflow.root_id", root_id.to_string()),
                KeyValue::new("horsies.wake_up.generation", generation),
                KeyValue::new("horsies.worker.id", i64::from(worker_id)),
                KeyValue::new("horsies.wake_up.end", end_text.to_owned()),
                KeyValue::new("horsies.wake_up.steps_recorded", i64::from(steps_recorded)),
            ],
            events: Vec::new(),
        });
    }

    // Step and wait spans.
    for row in &step_rows {
        let span_id: i64 = get(row, "span_id")?;
        let wake_up_span_id: i64 = get(row, "wake_up_span_id")?;
        let step_seq: i32 = get(row, "step_seq")?;
        let kind_code: i16 = get(row, "kind")?;
        let state: i16 = get(row, "state")?;
        let started: Option<DateTime<Utc>> = get(row, "started_at")?;
        let ended: Option<DateTime<Utc>> = get(row, "ended_at")?;
        let (Some(start), Some(end)) = (started, ended) else {
            continue;
        };
        let kind_text = step_kind_text(kind_code);
        let end_text = step_text(state);
        let is_wait = is_wait_kind(kind_code);
        let name = if is_wait {
            format!("horsies.wait.{kind_text}")
        } else {
            format!("horsies.step.{kind_text}")
        };
        let mut attrs = vec![
            KeyValue::new("horsies.workflow.id", run_id.to_string()),
            KeyValue::new("horsies.workflow.root_id", root_id.to_string()),
            KeyValue::new("horsies.step.seq", i64::from(step_seq)),
        ];
        if form == 1 {
            attrs.push(KeyValue::new(
                "horsies.workflow.node_index",
                i64::from(step_seq - 1),
            ));
        }
        if is_wait {
            attrs.push(KeyValue::new("horsies.wait.kind", kind_text.to_owned()));
            attrs.push(KeyValue::new("horsies.wait.outcome", end_text.to_owned()));
        } else {
            attrs.push(KeyValue::new("horsies.step.kind", kind_text.to_owned()));
            attrs.push(KeyValue::new("horsies.step.end", end_text.to_owned()));
        }
        let status = if matches!(state, 5 | 7) {
            Status::error(end_text.to_owned())
        } else {
            Status::Unset
        };
        let events = step_events.remove(&step_seq).unwrap_or_default();
        spans.push(SpanRecord {
            trace_id,
            span_id,
            parent_span_id: wake_up_span_id,
            name,
            kind: SpanKind::Internal,
            start,
            end,
            status,
            attributes: attrs,
            events,
        });
    }
    Ok(spans)
}

/// Builds the spans of the ended run `run`, inside its end transaction
/// before the commit. Gives no records when this process has no span sink.
pub(crate) async fn collect_run_spans_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Vec<SpanRecord>, BrokerError> {
    if !has_sink() {
        return Ok(Vec::new());
    }
    build_run_spans_in(tx, log, run, deadline).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    use crate::broker::core_rows::StatementLog;
    use crate::broker::workflow_reads::WorkflowRunLocation;
    use crate::core::history::identity::uuid7::mint_workflow_id;
    use crate::telemetry::logs::{LogFormat, LogSubscriber};
    use crate::telemetry::logs_tests::SharedBuffer;
    use crate::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
        GraphTaskNodeSpec, GraphTimerTarget,
    };
    use crate::workflow_engine::port_tests::support::{
        GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
    };
    use crate::workflow_engine::signals::{
        prepare_signal, send_signal, signal_match_key_digest, SignalDedup, SignalMatchKey,
        SignalSendAnswer, SignalSendRequest, SignalSender,
    };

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
        let match_key_digest = match_key.map(signal_match_key_digest);
        harness.register_builder(workflow, 1, move |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::signal_wait(
                    1,
                    "wait",
                    GraphSignalWaitNodeSpec {
                        signal_name: signal_name.clone(),
                        match_key_digest,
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
            expected_workflow_name: workflow.to_owned(),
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
        let captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        one_task_graph(&mut harness, "wf.main");
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let _ = harness.drive_until_quiescent(None, 50).await;

        let client = harness.db.client();
        let run_row = client
            .query_one(
                "SELECT run_trace_id, run_span_id, trace_id FROM horsies.horsies_workflow_runs WHERE id = $1",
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
                "SELECT span_id FROM horsies.horsies_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run],
            )
            .await
            .expect("step row")
            .get(0);
        let task_row = client
            .query_one(
                "SELECT trace_id, trace_carrier FROM horsies.horsies_task_runs \
                 WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("task row");
        assert_eq!(task_row.get::<_, Option<Uuid>>(0), Some(trace));
        let carrier: Option<String> = task_row.get(1);
        assert_eq!(parent_span_of_carrier(carrier.as_deref(), trace), step_span);
        assert_ne!(parent_span_of_carrier(carrier.as_deref(), trace), run_span);

        let spans = captured.lock().expect("capture").clone();
        let run_record = spans
            .iter()
            .find(|span| span.span_id == run_span)
            .expect("run span");
        assert_eq!(run_record.parent_span_id, 0);
        assert_eq!(run_record.trace_id, trace);
        let wake_ups: Vec<&SpanRecord> = spans
            .iter()
            .filter(|span| span.name.starts_with("horsies.wake_up."))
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
        assert_eq!(step_record.name, "horsies.step.queued_task");
        assert_eq!(step_record.trace_id, trace);
        assert_eq!(
            attribute_of(step_record, "horsies.step.kind").as_deref(),
            Some("queued_task")
        );
        assert_eq!(
            attribute_of(step_record, "horsies.step.end").as_deref(),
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
                "SELECT run_trace_id FROM horsies.horsies_workflow_runs WHERE id = $1",
                &[&parent],
            )
            .await
            .expect("parent run");
        let trace: Uuid = parent_row.get(0);
        let child: Uuid = client
            .query_one(
                "SELECT id FROM horsies.horsies_workflow_runs WHERE parent_workflow_run_id = $1",
                &[&parent],
            )
            .await
            .expect("child run")
            .get(0);
        let child_row = client
            .query_one(
                "SELECT trace_id, trace_carrier, run_trace_id, run_span_id \
                 FROM horsies.horsies_workflow_runs WHERE id = $1",
                &[&child],
            )
            .await
            .expect("child row");
        let parent_step_span: i64 = client
            .query_one(
                "SELECT span_id FROM horsies.horsies_workflow_run_steps \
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
        let _captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        one_task_graph(&mut harness, "wf.main");
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let row = harness
            .db
            .client()
            .query_one(
                "SELECT trace_id, trace_carrier, run_trace_id, run_span_id \
                 FROM horsies.horsies_workflow_runs WHERE id = $1",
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
                "SELECT run_trace_id, run_span_id FROM horsies.horsies_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row");
        let trace: Uuid = run_row.get(0);
        let run_span_id: i64 = run_row.get(1);
        let step_row = client
            .query_one(
                "SELECT span_id, wake_up_span_id FROM horsies.horsies_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1",
                &[&run],
            )
            .await
            .expect("step row");
        let wait_span_id: i64 = step_row.get(0);
        let opening_wake_up_span_id: i64 = step_row.get(1);
        let wake_ups = client
            .query(
                "SELECT wake_up_generation, span_id FROM horsies.horsies_workflow_run_wake_ups \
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

        let spans = captured.lock().expect("capture").clone();
        let run_span = spans
            .iter()
            .find(|span| span.span_id == run_span_id)
            .expect("run span");
        assert_eq!(run_span.name, "horsies.workflow.wf.sig");
        assert_eq!(run_span.trace_id, trace);
        assert_eq!(run_span.parent_span_id, 0);
        assert_eq!(run_span.events.len(), 2);
        assert_eq!(run_span.events[0].name, "horsies.signal.accepted");
        assert_eq!(
            event_attribute_of(&run_span.events[0], "horsies.signal.name").as_deref(),
            Some("approval")
        );
        assert_eq!(
            event_attribute_of(&run_span.events[0], "horsies.signal.seq").as_deref(),
            Some("1")
        );
        assert_eq!(
            event_attribute_of(&run_span.events[0], "horsies.signal.delivery").as_deref(),
            Some("delivered")
        );
        assert_eq!(run_span.events[1].name, "horsies.signal.consumed");
        assert_eq!(
            event_attribute_of(&run_span.events[1], "horsies.step.seq").as_deref(),
            Some("1")
        );

        let wait_span = spans
            .iter()
            .find(|span| span.span_id == wait_span_id)
            .expect("wait span");
        assert_eq!(wait_span.name, "horsies.wait.signal_wait");
        assert_eq!(wait_span.trace_id, trace);
        assert_eq!(wait_span.parent_span_id, first_wake_up_span_id);
        assert_ne!(wait_span.parent_span_id, second_wake_up_span_id);
        assert_eq!(
            attribute_of(wait_span, "horsies.wait.kind").as_deref(),
            Some("signal_wait")
        );
        assert_eq!(
            attribute_of(wait_span, "horsies.wait.outcome").as_deref(),
            Some("succeeded")
        );
        assert_eq!(wait_span.events.len(), 1);
        assert_eq!(wait_span.events[0].name, "horsies.signal.consumed");
        assert_eq!(
            event_attribute_of(&wait_span.events[0], "horsies.signal.name").as_deref(),
            Some("approval")
        );
        assert_eq!(
            event_attribute_of(&wait_span.events[0], "horsies.signal.seq").as_deref(),
            Some("1")
        );
        assert!(matches!(wait_span.status, Status::Unset));
        assert!(
            !spans
                .iter()
                .any(|span| span.name == "horsies.step.signal_wait"),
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
                "SELECT run_span_id FROM horsies.horsies_workflow_runs WHERE id = $1",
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
            .any(|event| event.name == "horsies.signal.accepted"));
        assert!(run_span
            .events
            .iter()
            .any(|event| event.name == "horsies.signal.consumed"));
        assert!(run_span
            .events
            .iter()
            .any(|event| event.name == "horsies.signal.not_consumed"));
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
        let captured = capture_into();
        let mut harness = GraphTestHarness::default_harness().await;
        one_task_graph(&mut harness, "wf.main");
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let begun = harness.begin_next_wake_up_of("wf.main").await;
        let client = harness.db.client();
        let status: String = client
            .query_one(
                "SELECT horsies.horsies_release_wake_up($1, $2, $3, $4, 10::smallint, NULL, NULL, 0, \
                 NULL, NULL, 1::smallint)",
                &[
                    &run,
                    &harness.workflow_class_id,
                    &harness.ids.worker_id,
                    &begun.claim_generation,
                ],
            )
            .await
            .expect("release the wake-up")
            .get(0);
        assert_eq!(status, "RELEASED");
        let _ = harness.drive_until_quiescent(None, 20).await;

        let run_span_id: i64 = client
            .query_one(
                "SELECT run_span_id FROM horsies.horsies_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row")
            .get(0);
        let wake_ups = client
            .query(
                "SELECT wake_up_generation, span_id, ended_how FROM horsies.horsies_workflow_run_wake_ups \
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
                    attribute_of(wake_up, "horsies.wake_up.end").as_deref(),
                    Some("worker_lost")
                );
                assert!(matches!(wake_up.status, Status::Error { .. }));
            }
        }
        harness.teardown().await;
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
