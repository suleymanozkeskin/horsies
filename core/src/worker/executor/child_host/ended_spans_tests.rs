//! The span of an attempt that the worker ended, in the handler child: the
//! client gets the facts of the span once per `worker_ended_span` frame; an
//! `events` frame and a scope with no spans call nothing; a client that
//! panics is caught; the parent builds the frame from the claim, with the
//! trace carrier of the task row and its origin, and builds none when the app
//! exports no traces. No database and no process: the service writes to a
//! socket pair.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::body_scope::BodyCarrier;
use super::ended_spans::{EndedAttempt, EndedSpanMaker, EndedSpanScope, EndedSpanStep, EndedSpans};
use super::handler_host::{serve_handlers, HandlerChildTimes};
use super::handlers::EventHandlerSet;
use super::panic::install_panic_hook;
use super::seats::ServeEnd;
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::handler_child::{
    no_spans, span_link, worker_ended_span_frame, SpanOffer, SpanSent, WorkerDecidedEnd,
    WorkerEndedSpans,
};
use crate::worker::executor::protocol::RunWorkflow;
use crate::worker::executor::protocol::{
    EventBatch, EventsFrame, ParentFrame, WireEvent, WorkerEndedSpanFrame,
};
use crate::worker::executor::slots::scripted::claimed_task_for_tests;
use crate::worker::executor::slots::{ClaimedTask, RetryFacts};
use perennial_core_model::catalog::{BuiltInCode, ChildProcessExitKind, SeatEndCode};
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::core::trace_carrier::{
    stored_trace, CarrierRefusalLog, PropagatedTrace, SendTrace,
};
use perennial_core_model::events::StepNumber;
use perennial_core_model::events::{
    AttemptNumber, FeedEventNotice, FeedNotice, IncidentSuspectsNotice, RunTrace,
    SuspectGroupNotice, TaskEndCauseNotice, TaskRunNotice, MAX_EVENT_NAME_CHARS,
    MAX_EVENT_SUSPECT_RUNS,
};
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_store::feed::event::{
    ChildProcessIncident, FeedEvent, IncidentExecutionMode, IncidentSuspects, SuspectGroup,
};
use perennial_core_store::feed::notices::notice_of;

/// The longest wait of a test for the service or a handler.
const WAIT: Duration = Duration::from_secs(10);

const TRACE_ID: &str = "0af7651916cd43dd8448eb211c80319c";
const STEP_SPAN_ID: &str = "b7ad6b7169203331";
const TASK_NAME: &str = "app.tasks.charge";
const QUEUE_NAME: &str = "payments";
const WORKER_ID: &str = "worker-7";

fn started_at() -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_nanos(1_700_000_000_000_123_456)
}

fn ended_at() -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_nanos(1_700_000_030_500_654_321)
}

fn traceparent(span_id: &str) -> String {
    format!("00-{TRACE_ID}-{span_id}-01")
}

/// The carrier that a send inside the step `STEP_SPAN_ID` stores.
fn step_trace() -> RunTrace {
    let carrier = BTreeMap::from([("traceparent".to_owned(), traceparent(STEP_SPAN_ID))]);
    let stored = stored_trace(
        SendTrace::Propagated(PropagatedTrace {
            carrier,
            trace_id: hex_bytes(TRACE_ID),
        }),
        &CarrierRefusalLog::new(),
    );
    let (kind, text, _trace_id) = stored.columns();
    assert_eq!(kind, "CARRIER");
    RunTrace::Carrier {
        text: BoundedText::new(text.expect("a stored carrier has its text").to_owned()).unwrap(),
    }
}

fn hex_bytes(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

/// The workflow node of the graph node tasks of these tests.
fn graph_node() -> RunWorkflow {
    RunWorkflow::InWorkflow {
        workflow_id: Uuid::from_u128(0x61),
        step_seq: StepNumber::try_from(3).unwrap(),
        root_workflow_id: Uuid::from_u128(0x62),
    }
}

/// A claimed task of attempt 2 that is `workflow` and has the trace `trace`.
fn claimed(workflow: RunWorkflow, trace: RunTrace) -> ClaimedTask {
    let mut task = claimed_task_for_tests(7, ExecutionMode::SharedThread);
    task.task_name = TASK_NAME.to_owned();
    task.queue_name = QUEUE_NAME.to_owned();
    task.workflow = workflow;
    task.trace = trace;
    task.retry = RetryFacts {
        retry_count: 1,
        max_retries: 3,
    };
    task
}

fn worker_id() -> BoundedText<255> {
    BoundedText::new(WORKER_ID.to_owned()).unwrap()
}

fn timed_out_at_kill() -> WorkerDecidedEnd {
    WorkerDecidedEnd {
        seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
        error_code: BuiltInCode::TaskTimeout,
        child_execution: ExecutionMode::Isolated,
        started_at: started_at(),
        ended_at: ended_at(),
    }
}

fn frame_of(task: &ClaimedTask) -> WorkerEndedSpanFrame {
    worker_ended_span_frame(task, &worker_id(), timed_out_at_kill()).unwrap()
}

/// The facts of one span that the client got, owned.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MadeSpan {
    task_id: Uuid,
    task_name: String,
    queue_name: String,
    attempt: u32,
    worker_id: String,
    execution: ExecutionMode,
    workflow: RunWorkflow,
    carrier: BodyCarrier,
    seat_end: SeatEndCode,
    error_code: BuiltInCode,
    started_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
}

impl MadeSpan {
    fn of(attempt: &EndedAttempt<'_>) -> Self {
        Self {
            task_id: attempt.task_id,
            task_name: attempt.task_name.to_owned(),
            queue_name: attempt.queue_name.to_owned(),
            attempt: attempt.attempt.get(),
            worker_id: attempt.worker_id.to_owned(),
            execution: attempt.execution,
            workflow: attempt.workflow,
            carrier: attempt.carrier.clone(),
            seat_end: attempt.seat_end,
            error_code: attempt.error_code,
            started_at: attempt.started_at,
            ended_at: attempt.ended_at,
        }
    }
}

/// What a test sees, in order: a span that the client made, or an event that
/// a handler took.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    Span(MadeSpan),
    Handled(FeedNotice),
}

/// A client that sends each span that it gets to a channel.
struct RecordingSpans {
    seen: Mutex<Sender<Seen>>,
}

impl EndedSpanMaker for RecordingSpans {
    fn make(&self, attempt: &EndedAttempt<'_>) {
        let _sent = self
            .seen
            .lock()
            .unwrap()
            .send(Seen::Span(MadeSpan::of(attempt)));
    }
}

/// A client whose every span panics.
struct PanickingSpans {
    calls: AtomicUsize,
}

impl EndedSpanMaker for PanickingSpans {
    fn make(&self, _attempt: &EndedAttempt<'_>) {
        let _counted = self.calls.fetch_add(1, Ordering::Relaxed);
        panic!("the exporter is gone");
    }
}

fn recording_spans(seen: Sender<Seen>) -> EndedSpans {
    EndedSpans::of_this_process(EndedSpanScope::MakeSpans(Arc::new(RecordingSpans {
        seen: Mutex::new(seen),
    })))
}

/// The next `count` values of `receiver`, each within [`WAIT`].
fn next_values<T>(receiver: &Receiver<T>, count: usize) -> Vec<T> {
    (0..count)
        .map(|_| {
            receiver
                .recv_timeout(WAIT)
                .unwrap_or_else(|error| panic!("no value within {WAIT:?}: {error}"))
        })
        .collect()
}

fn feed_event() -> FeedNotice {
    FeedNotice {
        event: FeedEventNotice::TaskRun {
            event: TaskRunNotice::Ended {
                run: Uuid::from_u128(7),
                end: perennial_core_model::catalog::RunEndKind::Completed,
                cause: TaskEndCauseNotice::NoCause,
            },
        },
    }
}

/// A handler child that serves `spans` with one handler of the feed events,
/// which tells `seen` about each event.
struct Serving {
    parent: tokio::sync::mpsc::Sender<ParentFrame>,
    service: tokio::task::JoinHandle<ServeEnd>,
    /// The parent's end of the socket. It lives until the service ended: a
    /// write to a closed peer exits the process with the parent-gone code,
    /// which ends the whole test binary.
    _peer: UnixStream,
}

impl Serving {
    fn start(spans: EndedSpans, seen_tx: Sender<Seen>) -> Serving {
        let (ours, peer) = UnixStream::pair().unwrap();
        let writer = FrameWriter::start(ours, 8, ProcessExit::Standard).unwrap();
        let handler_seen = Mutex::new(seen_tx);
        let mut set = EventHandlerSet::new();
        set.add_blocking::<FeedNotice>("events".to_owned(), move |event| {
            let _sent = handler_seen
                .lock()
                .unwrap()
                .send(Seen::Handled(event.clone()));
            Ok(())
        })
        .unwrap();
        let running = set.start(NonZeroUsize::new(16).unwrap()).unwrap();
        let (parent, mut frames) = tokio::sync::mpsc::channel(8);
        let times = HandlerChildTimes {
            stats_every: Duration::from_secs(60),
            drain: WAIT,
            last_stats: WAIT,
        };
        let service = tokio::spawn(async move {
            serve_handlers(running, &spans, writer, &mut frames, times).await
        });
        Serving {
            parent,
            service,
            _peer: peer,
        }
    }

    async fn send_span(&self, frame: WorkerEndedSpanFrame) {
        self.parent
            .send(ParentFrame::WorkerEndedSpan(frame))
            .await
            .unwrap();
    }

    async fn send_event(&self, event: FeedNotice) {
        let wire = WireEvent::of(&event.into()).unwrap();
        self.parent
            .send(ParentFrame::Events(EventsFrame {
                events: EventBatch::new(&[wire]).unwrap(),
            }))
            .await
            .unwrap();
    }

    async fn stop(self) {
        self.parent.send(ParentFrame::Stop).await.unwrap();
        assert_eq!(self.service.await.unwrap(), ServeEnd::Stopped);
    }
}

fn expected_span(workflow: RunWorkflow, trace: &RunTrace) -> MadeSpan {
    let carrier = match trace {
        RunTrace::Carrier { .. } => BodyCarrier::Carrier(BTreeMap::from([(
            "traceparent".to_owned(),
            traceparent(STEP_SPAN_ID),
        )])),
        RunTrace::NoCarrier => BodyCarrier::NoCarrier,
    };
    MadeSpan {
        task_id: Uuid::from_u128(7),
        task_name: TASK_NAME.to_owned(),
        queue_name: QUEUE_NAME.to_owned(),
        attempt: 2,
        worker_id: WORKER_ID.to_owned(),
        execution: ExecutionMode::Isolated,
        workflow,
        carrier,
        seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
        error_code: BuiltInCode::TaskTimeout,
        started_at: started_at(),
        ended_at: ended_at(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_span_frame_makes_one_span_with_the_facts_of_its_attempt() {
    let (seen_tx, seen) = channel::<Seen>();
    let serving = Serving::start(recording_spans(seen_tx.clone()), seen_tx);
    let task = claimed(RunWorkflow::NotInWorkflow, step_trace());

    serving.send_span(frame_of(&task)).await;
    let values = tokio::task::block_in_place(|| next_values(&seen, 1));
    serving.stop().await;

    assert_eq!(
        values,
        vec![Seen::Span(expected_span(
            RunWorkflow::NotInWorkflow,
            &task.trace
        ))]
    );
    assert!(seen.try_recv().is_err(), "no other span");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_span_of_a_graph_node_task_names_its_workflow_node_and_root() {
    let (seen_tx, seen) = channel::<Seen>();
    let serving = Serving::start(recording_spans(seen_tx.clone()), seen_tx);
    let task = claimed(graph_node(), RunTrace::NoCarrier);

    serving.send_span(frame_of(&task)).await;
    let values = tokio::task::block_in_place(|| next_values(&seen, 1));
    serving.stop().await;

    assert_eq!(
        values,
        vec![Seen::Span(expected_span(
            graph_node(),
            &RunTrace::NoCarrier
        ))]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feed_event_reaches_its_handler_and_makes_no_span() {
    let (seen_tx, seen) = channel::<Seen>();
    let serving = Serving::start(recording_spans(seen_tx.clone()), seen_tx);

    serving.send_event(feed_event()).await;
    let values = tokio::task::block_in_place(|| next_values(&seen, 1));
    serving.stop().await;

    assert_eq!(values, vec![Seen::Handled(feed_event())]);
    assert!(seen.try_recv().is_err(), "no span for an event");
}

/// The suspects of an incident as the feed holds them: a group of task runs
/// that fills the list of run ids of a group, a group of workflow runs with
/// its version, and a group with the largest name.
fn incident_suspects() -> Vec<SuspectGroup> {
    let runs = |first: u128, count: usize| -> Vec<Uuid> {
        (0..count)
            .map(|at| Uuid::from_u128(first + at as u128))
            .collect()
    };
    vec![
        SuspectGroup::TaskRuns {
            name: TASK_NAME.to_owned(),
            count: 90,
            already_suspects: 4,
            runs: runs(1_000, MAX_EVENT_SUSPECT_RUNS),
        },
        SuspectGroup::WorkflowRuns {
            name: "billing.monthly".to_owned(),
            version: 3,
            count: 2,
            already_suspects: 0,
            runs: runs(2_000, 2),
        },
        SuspectGroup::TaskRuns {
            name: "n".repeat(MAX_EVENT_NAME_CHARS),
            count: 1,
            already_suspects: 1,
            runs: Vec::new(),
        },
    ]
}

fn incident_of(suspects: IncidentSuspects) -> FeedEvent {
    FeedEvent::ChildProcessIncident(ChildProcessIncident {
        incident_id: 77,
        at: started_at(),
        execution_mode: IncidentExecutionMode::SharedAsync,
        exit_kind: ChildProcessExitKind::OsSignal,
        worker_id: 5,
        exit_value: Some(11),
        suspect_count: 93,
        suspects,
    })
}

/// An incident that holds suspect groups reaches a handler with every group
/// and every run id of each, in the order of the feed event; an incident whose
/// row was swept reaches it as `DroppedByRetention`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incident_reaches_its_handler_with_every_suspect_group() {
    let groups = incident_suspects();
    let with_groups = notice_of(&incident_of(IncidentSuspects::Groups(groups.clone())))
        .expect("an incident with suspects has a wire form");
    let swept = notice_of(&incident_of(IncidentSuspects::DroppedByRetention))
        .expect("an incident without suspects has a wire form");
    let (seen_tx, seen) = channel::<Seen>();
    let serving = Serving::start(recording_spans(seen_tx.clone()), seen_tx);

    serving.send_event(with_groups.clone()).await;
    serving.send_event(swept.clone()).await;
    let values = tokio::task::block_in_place(|| next_values(&seen, 2));
    serving.stop().await;

    assert_eq!(
        values,
        vec![Seen::Handled(with_groups), Seen::Handled(swept)]
    );
    let Seen::Handled(FeedNotice {
        event:
            FeedEventNotice::ChildProcessIncident {
                suspects: IncidentSuspectsNotice::Groups { groups: received },
                ..
            },
    }) = &values[0]
    else {
        panic!("the handler got no suspect groups: {:?}", values[0]);
    };
    assert_eq!(received.items().len(), groups.len());
    let [SuspectGroupNotice::TaskRuns { runs, count, .. }, SuspectGroupNotice::WorkflowRuns { version, .. }, SuspectGroupNotice::TaskRuns { name, .. }] =
        received.items()
    else {
        panic!("the groups are not in the order of the feed event: {received:?}");
    };
    assert_eq!(runs.items().len(), MAX_EVENT_SUSPECT_RUNS);
    assert_eq!(count.get(), 90);
    assert_eq!(version.get(), 3);
    assert_eq!(name.as_str().len(), MAX_EVENT_NAME_CHARS);
}

#[test]
fn a_scope_with_no_spans_calls_no_client() {
    let spans = EndedSpans::of_this_process(EndedSpanScope::NoSpans);
    let frame = frame_of(&claimed(RunWorkflow::NotInWorkflow, RunTrace::NoCarrier));
    assert_eq!(spans.make(&frame), EndedSpanStep::SpansOff);
}

#[test]
fn a_client_that_panics_is_caught_and_the_next_span_is_made() {
    install_panic_hook();
    let maker = Arc::new(PanickingSpans {
        calls: AtomicUsize::new(0),
    });
    let spans = EndedSpans::of_this_process(EndedSpanScope::MakeSpans(
        Arc::clone(&maker) as Arc<dyn EndedSpanMaker>
    ));
    let frame = frame_of(&claimed(RunWorkflow::NotInWorkflow, RunTrace::NoCarrier));

    assert_eq!(spans.make(&frame), EndedSpanStep::Panicked);
    assert_eq!(spans.make(&frame), EndedSpanStep::Panicked);
    assert_eq!(maker.calls.load(Ordering::Relaxed), 2);
}

/// The attempt of a task that its worker killed at the deadline: the parent
/// builds the frame from the claim, the handler child makes the span, and the
/// span has the end time of the worker, the code of the attempt row and the
/// carrier of the task row. The span that the killed child opened never
/// ended; this one closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_ended_attempt_span_closes() {
    let (link, queue) = span_link();
    let parent = WorkerEndedSpans::ToHandlerChild {
        link: link.clone(),
        worker_id: worker_id(),
    };
    let task = claimed(RunWorkflow::NotInWorkflow, step_trace());

    let sent = parent.attempt_ended(&task, timed_out_at_kill());
    assert_eq!(sent, SpanSent::Offered(SpanOffer::Queued));
    let frames = queue.take_waiting();
    assert_eq!(frames.len(), 1);

    let (seen_tx, seen) = channel::<Seen>();
    let serving = Serving::start(recording_spans(seen_tx.clone()), seen_tx);
    for frame in frames {
        serving.send_span(frame).await;
    }
    let values = tokio::task::block_in_place(|| next_values(&seen, 1));
    serving.stop().await;

    let Seen::Span(span) = &values[0] else {
        panic!("one span, not {values:?}");
    };
    assert_eq!(span.ended_at, ended_at());
    assert!(span.ended_at > span.started_at);
    assert_eq!(span.error_code, BuiltInCode::TaskTimeout);
    assert_eq!(span.attempt, AttemptNumber::try_from(2).unwrap().get());
    assert_eq!(link.dropped(), 0);
}

/// A worker whose app exports no traces builds and sends no frame.
#[test]
fn a_worker_with_no_trace_endpoint_sends_no_span_frame() {
    let task = claimed(RunWorkflow::NotInWorkflow, step_trace());
    let sent = WorkerEndedSpans::NoSpans.attempt_ended(&task, timed_out_at_kill());
    assert_eq!(sent, SpanSent::NotWanted);
    assert!(no_spans().take_waiting().is_empty());
}

/// A run starts a wake-up, whose step sends a child task: the carrier that
/// the step's send stored on the child's row reaches the span of that
/// child's attempt that the worker ended, unchanged, in the trace of the
/// run. The core adds no span of its own: the span of each level is the
/// client's, and the carrier links them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn otel_run_wakeup_step_child_span_tree() {
    let (link, queue) = span_link();
    let parent = WorkerEndedSpans::ToHandlerChild {
        link,
        worker_id: worker_id(),
    };
    // The child task of the step: its row stores the carrier of the step
    // span, whose trace is the trace of the run and its wake-up.
    let child = claimed(graph_node(), step_trace());
    let _sent = parent.attempt_ended(&child, timed_out_at_kill());
    let frame = queue.take_waiting().remove(0);
    let RunTrace::Carrier { text } = &frame.trace else {
        panic!("the frame carries the carrier of the row");
    };
    let carrier: BTreeMap<String, String> = serde_json::from_str(text.as_str()).unwrap();
    assert_eq!(carrier["traceparent"], traceparent(STEP_SPAN_ID));

    let (seen_tx, seen) = channel::<Seen>();
    let serving = Serving::start(recording_spans(seen_tx.clone()), seen_tx);
    serving.send_span(frame).await;
    let values = tokio::task::block_in_place(|| next_values(&seen, 1));
    serving.stop().await;

    let Seen::Span(span) = &values[0] else {
        panic!("one span, not {values:?}");
    };
    // The parent of the child's attempt span is the step span, in the trace
    // of the run.
    assert_eq!(
        span.carrier,
        BodyCarrier::Carrier(BTreeMap::from([(
            "traceparent".to_owned(),
            traceparent(STEP_SPAN_ID)
        )]))
    );
    assert_eq!(span.workflow, graph_node());
}
