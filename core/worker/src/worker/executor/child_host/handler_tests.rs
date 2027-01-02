//! The handler child of a Rust binary: the registration of the handlers,
//! the dispatch by event type, a handler that fails or panics, a handler
//! that blocks its thread, the `handler_stats` frames, the stop, and the
//! start hooks. No database and no process: the handlers run on their
//! threads in the test process, and the service writes to a socket pair.

use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::ended_spans::{EndedSpanScope, EndedSpans, HandlerSpanSource};
use super::handler_host::{
    boot_and_serve_handlers_on, decode_wire_event, serve_handlers, span_scope_of,
    HandlerChildTimes, UndecodedEvent,
};
use super::handlers::{
    is_logged, Drained, EventHandlerRefused, EventHandlerSet, HandlerChildApp, HandlerError,
    HANDLER_ERROR_LOG_EVERY,
};
use super::host::ChildHostExit;
use super::link::read_frame;
use super::panic::install_panic_hook;
use super::seats::ServeEnd;
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    decode_child_frame, BootDetail, BootErrorName, BootFailedFrame, ChildFrame, ChildKind,
    ChildLogLevel, ChildProgram, EventBatch, EventsFrame, FrameReader, HandlerCounts, InitFrame,
    ParentFrame, ReportedBootCause, WireEvent, MAX_EVENT_HANDLERS,
};
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::child_start::{
    ChildHookFailure, ChildStartFacts, ChildStartFuture, ChildStartHook, NamedChildStartHook,
};
use perennial_core_model::core::error::EngineErrorCode;
use perennial_core_model::events::{
    AnyEvent, EventDecodeError, EventTypeName, FeedEventNotice, FeedNotice, TaskEndCauseNotice,
    TaskRunNotice,
};
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::thread_end::before_this_thread_ends;
use perennial_core_model::worker_manifest::EventHandlers;

/// The longest wait of a test for a handler.
const WAIT: Duration = Duration::from_secs(10);

/// A queue of 16 events: room for every event of a test that does not fill
/// a queue on purpose.
fn roomy() -> NonZeroUsize {
    NonZeroUsize::new(16).unwrap()
}

fn time() -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_nanos(1_700_000_000_123_456_789)
}

/// A feed event of a task run that ended; the run id holds `number`, so a
/// test tells its events apart.
fn task_ended(number: u32) -> FeedNotice {
    FeedNotice {
        event: FeedEventNotice::TaskRun {
            event: TaskRunNotice::Ended {
                run: Uuid::from_u128(u128::from(number)),
                end: perennial_core_model::catalog::RunEndKind::Completed,
                cause: TaskEndCauseNotice::NoCause,
            },
        },
    }
}

/// The number of a [`task_ended`] event.
fn number_of(event: &FeedNotice) -> u32 {
    match &event.event {
        FeedEventNotice::TaskRun {
            event: TaskRunNotice::Ended { run, .. },
        } => u32::try_from(run.as_u128()).expect("a number of a test event"),
        other => panic!("not a task_ended event: {other:?}"),
    }
}

async fn ignore_event(_event: FeedNotice) -> Result<(), HandlerError> {
    Ok(())
}

fn ignore_event_blocking(_event: FeedNotice) -> Result<(), HandlerError> {
    Ok(())
}

/// The next value of `receiver`, at most [`WAIT`].
fn next<T>(receiver: &Receiver<T>) -> T {
    receiver
        .recv_timeout(WAIT)
        .unwrap_or_else(|error| panic!("no value within {WAIT:?}: {error}"))
}

/// Every value that `receiver` holds now.
fn drained<T>(receiver: &Receiver<T>) -> Vec<T> {
    receiver.try_iter().collect()
}

fn small_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// The events frame of `events`, in order.
fn events_frame(events: &[AnyEvent]) -> EventsFrame {
    let wire: Vec<WireEvent> = events
        .iter()
        .map(|event| WireEvent::of(event).unwrap())
        .collect();
    EventsFrame {
        events: EventBatch::new(&wire).unwrap(),
    }
}

/// The counts of `handler`: its name, errors and drops.
fn counts(handler: &str, errors: u64, dropped: u64) -> HandlerCounts {
    HandlerCounts {
        handler: BoundedText::new(handler.to_owned()).unwrap(),
        errors,
        dropped,
    }
}

#[test]
fn a_handler_set_refuses_a_bad_name_a_repeated_name_and_one_handler_too_many() {
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("audit.slots".to_owned(), ignore_event_blocking)
        .unwrap();
    assert_eq!(
        set.add_async::<FeedNotice>("audit.slots".to_owned(), ignore_event),
        Err(EventHandlerRefused::RepeatedName {
            name: "audit.slots".to_owned()
        })
    );
    for bad in [String::new(), "(unknown)".to_owned(), "x".repeat(256)] {
        let refused = set.add_async::<FeedNotice>(bad.clone(), ignore_event);
        assert!(
            matches!(refused, Err(EventHandlerRefused::InvalidName { .. })),
            "{bad:?}: {refused:?}"
        );
    }
    assert_eq!(set.len(), 1);
    for index in 1..MAX_EVENT_HANDLERS {
        set.add_blocking::<FeedNotice>(format!("audit.slots.{index}"), ignore_event_blocking)
            .unwrap();
    }
    assert_eq!(set.len(), MAX_EVENT_HANDLERS);
    assert_eq!(
        set.add_async::<FeedNotice>("one.more".to_owned(), ignore_event),
        Err(EventHandlerRefused::TooMany {
            name: "one.more".to_owned()
        })
    );
    assert_eq!(set.len(), MAX_EVENT_HANDLERS);
}

/// Each refusal kind has the code of the same refusal of the Python
/// registration: `EVENT_HANDLER_INVALID_NAME` for a name, `EVENT_HANDLER_DUPLICATE_NAME` for a repeated name,
/// `EVENT_HANDLER_LIMIT` for a 33rd handler. Each is a config code.
#[test]
fn each_handler_refusal_has_the_code_of_the_python_refusal() {
    let cases = [
        (
            EventHandlerRefused::InvalidName {
                cause: "empty".to_owned(),
            },
            EngineErrorCode::EventHandlerInvalidName,
            "EVENT_HANDLER_INVALID_NAME",
        ),
        (
            EventHandlerRefused::RepeatedName {
                name: "audit".to_owned(),
            },
            EngineErrorCode::EventHandlerDuplicateName,
            "EVENT_HANDLER_DUPLICATE_NAME",
        ),
        (
            EventHandlerRefused::TooMany {
                name: "one.more".to_owned(),
            },
            EngineErrorCode::EventHandlerLimit,
            "EVENT_HANDLER_LIMIT",
        ),
    ];
    for (refused, code, text) in cases {
        assert_eq!(refused.code(), code, "{refused:?}");
        assert_eq!(refused.code().as_code_str(), text, "{refused:?}");
        assert!(refused.code().is_config_error(), "{refused:?}");
    }
}

#[test]
fn the_manifest_names_each_handler_and_its_event_type_in_registration_order() {
    let mut set = EventHandlerSet::new();
    assert_eq!(set.manifest(), EventHandlers::NoHandlers);
    set.add_async::<FeedNotice>("audit.claims".to_owned(), ignore_event)
        .unwrap();
    set.add_blocking::<FeedNotice>("audit.slots".to_owned(), ignore_event_blocking)
        .unwrap();
    let names: Vec<(&str, EventTypeName)> = set.names().collect();
    assert_eq!(
        names,
        vec![
            ("audit.claims", EventTypeName::FeedNotice),
            ("audit.slots", EventTypeName::FeedNotice),
        ]
    );
    assert_eq!(
        serde_json::to_value(set.manifest()).unwrap(),
        serde_json::json!({
            "kind": "HANDLERS",
            "handlers": [
                {"name": "audit.claims", "event_type": "FeedNotice"},
                {"name": "audit.slots", "event_type": "FeedNotice"}
            ]
        })
    );
}

/// Each handler gets every event of its type, in the order of the offers:
/// handlers of one type do not share events.
#[test]
fn each_handler_gets_every_event_of_its_type_in_the_order_of_the_offers() {
    let (claims_seen, claims) = channel::<u32>();
    let (slots_seen, slots) = channel::<u32>();
    let (slots_again_seen, slots_again) = channel::<u32>();
    let mut set = EventHandlerSet::new();
    set.add_async::<FeedNotice>(
        "claims".to_owned(),
        async move |event: FeedNotice| -> Result<(), HandlerError> {
            let _sent = claims_seen.send(number_of(&event));
            Ok(())
        },
    )
    .unwrap();
    set.add_blocking::<FeedNotice>("slots".to_owned(), move |event| {
        let _sent = slots_seen.send(number_of(&event));
        Ok(())
    })
    .unwrap();
    set.add_async::<FeedNotice>(
        "slots.again".to_owned(),
        async move |event: FeedNotice| -> Result<(), HandlerError> {
            let _sent = slots_again_seen.send(number_of(&event));
            Ok(())
        },
    )
    .unwrap();
    let running = set.start(roomy()).unwrap();
    for number in [1, 3, 2, 4] {
        running.offer(&AnyEvent::from(task_ended(number)));
    }
    let order = [1, 3, 2, 4];
    assert_eq!(
        [next(&claims), next(&claims), next(&claims), next(&claims)],
        order
    );
    assert_eq!(
        [next(&slots), next(&slots), next(&slots), next(&slots)],
        order
    );
    assert_eq!(
        [
            next(&slots_again),
            next(&slots_again),
            next(&slots_again),
            next(&slots_again)
        ],
        order
    );
    let tallies = running.tallies();
    assert_eq!(
        small_runtime().block_on(running.stop(WAIT)),
        Drained::AllFinished
    );
    assert!(drained(&claims).is_empty());
    assert!(drained(&slots).is_empty());
    assert_eq!(
        tallies.counts().handlers(),
        [
            counts("claims", 0, 0),
            counts("slots", 0, 0),
            counts("slots.again", 0, 0),
        ]
    );
}

/// A handler that panics or returns an error is counted, and takes its
/// next event: an async handler and a blocking handler alike.
#[test]
fn a_handler_that_panics_or_fails_is_counted_and_takes_its_next_event() {
    install_panic_hook();
    let (async_seen, async_slots) = channel::<u32>();
    let (blocking_seen, blocking_slots) = channel::<u32>();
    let mut set = EventHandlerSet::new();
    set.add_async::<FeedNotice>(
        "async.flaky".to_owned(),
        async move |event: FeedNotice| -> Result<(), HandlerError> {
            match number_of(&event) {
                0 => panic!("the async handler panicked at slot 0"),
                1 => Err(HandlerError::new("the async handler failed at slot 1")),
                slot => {
                    let _sent = async_seen.send(slot);
                    Ok(())
                }
            }
        },
    )
    .unwrap();
    set.add_blocking::<FeedNotice>("blocking.flaky".to_owned(), move |event| {
        match number_of(&event) {
            0 => panic!("the blocking handler panicked at slot 0"),
            1 => Err(HandlerError::new("the blocking handler failed at slot 1")),
            slot => {
                let _sent = blocking_seen.send(slot);
                Ok(())
            }
        }
    })
    .unwrap();
    let running = set.start(roomy()).unwrap();
    for slot in 0..=2 {
        running.offer(&AnyEvent::from(task_ended(slot)));
    }
    assert_eq!(next(&async_slots), 2);
    assert_eq!(next(&blocking_slots), 2);
    let tallies = running.tallies();
    assert_eq!(
        tallies.counts().handlers(),
        [counts("async.flaky", 2, 0), counts("blocking.flaky", 2, 0)]
    );
    // Both threads live: each takes one more event after its failures.
    running.offer(&AnyEvent::from(task_ended(5)));
    assert_eq!(next(&async_slots), 5);
    assert_eq!(next(&blocking_slots), 5);
    assert_eq!(
        small_runtime().block_on(running.stop(WAIT)),
        Drained::AllFinished
    );
}

/// An async handler that blocks its thread fills its own queue: the events
/// past its bound drop and count for it alone, and another handler of the
/// same type takes every event. Released, it takes the events of its queue.
#[test]
fn a_blocking_handler_drops_its_events_and_the_others_take_theirs() {
    let (stuck_took, stuck_slots) = channel::<u32>();
    let (release, released) = channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let (free_took, free_slots) = channel::<u32>();
    let mut set = EventHandlerSet::new();
    set.add_async::<FeedNotice>(
        "stuck".to_owned(),
        async move |event: FeedNotice| -> Result<(), HandlerError> {
            let _sent = stuck_took.send(number_of(&event));
            // Blocks the thread of this handler, and its runtime, until the
            // test releases it.
            let _released = released.lock().unwrap().recv();
            Ok(())
        },
    )
    .unwrap();
    set.add_blocking::<FeedNotice>("free".to_owned(), move |event| {
        let _sent = free_took.send(number_of(&event));
        Ok(())
    })
    .unwrap();
    let capacity = NonZeroUsize::new(2).unwrap();
    let running = set.start(capacity).unwrap();
    running.offer(&AnyEvent::from(task_ended(0)));
    assert_eq!(next(&stuck_slots), 0);
    assert_eq!(next(&free_slots), 0);
    for slot in 1..=5 {
        running.offer(&AnyEvent::from(task_ended(slot)));
        // The free handler takes each event before the next offer.
        assert_eq!(next(&free_slots), slot);
    }
    let tallies = running.tallies();
    // Slots 1 and 2 wait in the stuck queue; slots 3, 4 and 5 dropped.
    assert_eq!(
        tallies.counts().handlers(),
        [counts("stuck", 0, 3), counts("free", 0, 0)]
    );
    assert!(drained(&stuck_slots).is_empty());
    drop(release);
    assert_eq!([next(&stuck_slots), next(&stuck_slots)], [1, 2]);
    assert_eq!(
        small_runtime().block_on(running.stop(WAIT)),
        Drained::AllFinished
    );
}

/// A handler of the host language can hold something for its thread between two
/// events. Both kinds of handler threads run what it left, when the queue is closed.
#[test]
fn the_thread_of_a_handler_runs_what_the_handler_left_for_the_end_of_the_thread() {
    static ENDED: Mutex<Vec<ThreadId>> = Mutex::new(Vec::new());
    fn leave_work() -> ThreadId {
        let left = before_this_thread_ends(|| {
            ENDED.lock().unwrap().push(thread::current().id());
        });
        assert_eq!(left, Ok(()));
        thread::current().id()
    }

    let (ran, threads) = channel::<ThreadId>();
    let ran_async = ran.clone();
    let mut set = EventHandlerSet::new();
    set.add_async::<FeedNotice>(
        "async".to_owned(),
        async move |_event: FeedNotice| -> Result<(), HandlerError> {
            let _sent = ran_async.send(leave_work());
            Ok(())
        },
    )
    .unwrap();
    set.add_blocking::<FeedNotice>("blocking".to_owned(), move |_event| {
        let _sent = ran.send(leave_work());
        Ok(())
    })
    .unwrap();
    let running = set.start(roomy()).unwrap();
    running.offer(&AnyEvent::from(task_ended(0)));
    let used = [next(&threads), next(&threads)];
    assert_ne!(used[0], used[1]);
    assert_eq!(
        small_runtime().block_on(running.stop(WAIT)),
        Drained::AllFinished
    );

    // A thread gives the mark of its handler before it ends.
    let started = std::time::Instant::now();
    while ENDED.lock().unwrap().len() < used.len() && started.elapsed() < WAIT {
        thread::sleep(Duration::from_millis(1));
    }
    let ended = ENDED.lock().unwrap();
    assert_eq!(ended.len(), used.len());
    assert!(used.iter().all(|id| ended.contains(id)));
}

/// At the stop, a handler that does not take the events of its queue within
/// the drain bound is named; the stop does not wait for it.
#[test]
fn the_stop_names_a_handler_that_does_not_drain_in_time() {
    let (took, taken) = channel::<u32>();
    let (release, released) = channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("slow".to_owned(), move |event| {
        let _sent = took.send(number_of(&event));
        let _released = released.lock().unwrap().recv();
        Ok(())
    })
    .unwrap();
    let running = set.start(roomy()).unwrap();
    running.offer(&AnyEvent::from(task_ended(0)));
    assert_eq!(next(&taken), 0);
    let drain = Duration::from_millis(100);
    let started = std::time::Instant::now();
    assert_eq!(
        small_runtime().block_on(running.stop(drain)),
        Drained::Unfinished(vec!["slow".to_owned()])
    );
    assert!(started.elapsed() < WAIT);
    drop(release);
}

/// The service: each event of an `events` frame reaches the handlers of its
/// type; a `handler_stats` frame goes out each interval with the totals of
/// each handler; at the stop frame the handlers drain and the last frame
/// holds the final totals.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_service_hands_out_the_events_and_reports_the_totals_of_each_handler() {
    let (ours, theirs) = UnixStream::pair().unwrap();
    let reading = std::thread::spawn(move || {
        let mut reader = FrameReader::new();
        let mut stream = &theirs;
        let mut frames = Vec::new();
        while let Ok(raw) = read_frame(&mut stream, &mut reader) {
            frames.push(decode_child_frame(&raw.meta, raw.body).unwrap());
        }
        frames
    });
    let writer = FrameWriter::start(ours, 8, ProcessExit::Standard).unwrap();
    let (slots_seen, slots) = channel::<u32>();
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("slots".to_owned(), move |event| {
        let _sent = slots_seen.send(number_of(&event));
        Ok(())
    })
    .unwrap();
    set.add_async::<FeedNotice>(
        "claims.failing".to_owned(),
        async |_event: FeedNotice| -> Result<(), HandlerError> {
            Err(HandlerError::new("the claim was not written"))
        },
    )
    .unwrap();
    let running = set.start(roomy()).unwrap();
    let (parent, mut frames) = tokio::sync::mpsc::channel(8);
    let times = HandlerChildTimes {
        stats_every: Duration::from_millis(50),
        drain: WAIT,
        last_stats: WAIT,
    };
    let service = tokio::spawn(async move {
        serve_handlers(running, &EndedSpans::none(), writer, &mut frames, times).await
    });
    let batch = events_frame(&[
        AnyEvent::from(task_ended(1)),
        AnyEvent::from(task_ended(1)),
        AnyEvent::from(task_ended(2)),
    ]);
    parent.send(ParentFrame::Events(batch)).await.unwrap();
    let seen = tokio::task::block_in_place(|| [next(&slots), next(&slots), next(&slots)]);
    assert_eq!(seen, [1, 1, 2]);
    // At least one interval passes: a stats frame of the interval goes out.
    tokio::time::sleep(Duration::from_millis(200)).await;
    parent.send(ParentFrame::Stop).await.unwrap();
    assert_eq!(service.await.unwrap(), ServeEnd::Stopped);
    // The service dropped the writer, so the socket ends after its frames.
    let written = tokio::task::spawn_blocking(move || reading.join().unwrap())
        .await
        .unwrap();
    assert!(written.len() >= 2, "{written:?}");
    let stats: Vec<_> = written
        .iter()
        .map(|frame| match frame {
            ChildFrame::HandlerStats(stats) => stats,
            other => panic!("a handler child sends handler_stats frames only, not {other:?}"),
        })
        .collect();
    let last = stats.last().unwrap();
    assert_eq!(
        last.handlers.handlers(),
        [counts("slots", 0, 0), counts("claims.failing", 3, 0)]
    );
    for frame in &stats {
        assert_eq!(frame.handlers.handlers().len(), 2);
    }
}

/// A run or init frame is not a frame of a handler child: the service ends
/// with the bad-frame end at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_init_frame_after_the_boot_ends_the_service_as_a_bad_frame() {
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let writer = FrameWriter::start(ours, 8, ProcessExit::Standard).unwrap();
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("slots".to_owned(), ignore_event_blocking)
        .unwrap();
    let running = set.start(roomy()).unwrap();
    let (parent, mut frames) = tokio::sync::mpsc::channel(8);
    let init = InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-child-handler".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: ChildKind::Handler,
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    };
    parent.send(ParentFrame::Init(init)).await.unwrap();
    let times = HandlerChildTimes {
        stats_every: Duration::from_secs(60),
        ..HandlerChildTimes::CHILD
    };
    let end = serve_handlers(running, &EndedSpans::none(), writer, &mut frames, times).await;
    assert_eq!(end, ServeEnd::BadParentFrame);
}

/// The handler child runs its own start hooks, in registration order, before
/// its handlers start; the first failure ends the child with exit code 173
/// and runs no later hook.
#[test]
fn the_start_hooks_of_the_handler_child_run_in_order_and_a_failure_exits_173() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recording = |name: &'static str| {
        let calls = Arc::clone(&calls);
        NamedChildStartHook {
            name: name.to_owned(),
            start: Box::new(move |_facts| -> ChildStartFuture {
                Box::pin(async move {
                    calls.lock().unwrap().push(name);
                    Ok(())
                })
            }),
        }
    };
    let failing = NamedChildStartHook {
        name: "exporter".to_owned(),
        start: Box::new(|_facts| -> ChildStartFuture {
            Box::pin(async {
                Err(ChildHookFailure {
                    cause: "the exporter did not start".to_owned(),
                })
            })
        }),
    };
    let mut handlers = EventHandlerSet::new();
    handlers
        .add_blocking::<FeedNotice>("slots".to_owned(), ignore_event_blocking)
        .unwrap();
    let app = HandlerChildApp {
        handlers,
        start_hook: ChildStartHook::Run(vec![recording("first"), failing, recording("third")]),
        ended_spans: HandlerSpanSource::Scope(EndedSpanScope::NoSpans),
    };
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let exit = boot_and_serve_handlers_on(
        &runtime,
        app,
        &perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        &ours,
        FrameReader::new(),
        ProcessExit::Standard,
    );
    assert_eq!(exit, ChildHostExit::ChildHookFailed);
    assert_eq!(exit.exit_code(), 173);
    assert_eq!(*calls.lock().unwrap(), vec!["first"]);
    runtime.shutdown_background();
}

/// A start hook of the handler child gets the facts of a handler child.
#[test]
fn a_start_hook_of_the_handler_child_gets_the_handler_facts() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recording = {
        let seen = Arc::clone(&seen);
        NamedChildStartHook {
            name: "exporter".to_owned(),
            start: Box::new(move |facts| -> ChildStartFuture {
                Box::pin(async move {
                    seen.lock().unwrap().push(facts);
                    // The failure ends the boot here, so the test needs no
                    // parent.
                    Err(ChildHookFailure {
                        cause: "the test stops the boot".to_owned(),
                    })
                })
            }),
        }
    };
    let app = HandlerChildApp {
        handlers: EventHandlerSet::new(),
        start_hook: ChildStartHook::Run(vec![recording]),
        ended_spans: HandlerSpanSource::Scope(EndedSpanScope::NoSpans),
    };
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let exit = boot_and_serve_handlers_on(
        &runtime,
        app,
        &perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        &ours,
        FrameReader::new(),
        ProcessExit::Standard,
    );
    assert_eq!(exit, ChildHostExit::ChildHookFailed);
    assert_eq!(*seen.lock().unwrap(), vec![ChildStartFacts::Handler]);
    runtime.shutdown_background();
}

/// The first failure or drop of a handler is logged, then one per
/// `HANDLER_ERROR_LOG_EVERY`.
#[test]
fn the_first_failure_and_then_one_per_bound_are_logged() {
    assert!(is_logged(1));
    assert!(!is_logged(2));
    assert!(!is_logged(HANDLER_ERROR_LOG_EVERY - 1));
    assert!(is_logged(HANDLER_ERROR_LOG_EVERY));
    assert!(!is_logged(HANDLER_ERROR_LOG_EVERY + 1));
    assert!(is_logged(HANDLER_ERROR_LOG_EVERY * 2));
}

/// An event of a frame decodes on its own: a text that is not JSON and an
/// unknown event type each reach no handler, with their cause.
#[test]
fn an_event_decodes_on_its_own_and_a_bad_event_names_its_cause() {
    let event = AnyEvent::from(task_ended(7));
    let wire = WireEvent::of(&event).unwrap();
    assert_eq!(decode_wire_event(wire.as_str()).unwrap(), event);
    assert!(matches!(
        decode_wire_event("[\"FeedNotice\","),
        Err(UndecodedEvent::NotJson(_))
    ));
    assert!(matches!(
        decode_wire_event("[\"NoSuchEvent\"]"),
        Err(UndecodedEvent::Refused(
            EventDecodeError::UnknownEventType { .. }
        ))
    ));
}

/// A handler's `?` takes any error; its text is the logged cause.
#[test]
fn a_handler_error_keeps_the_text_of_its_cause() {
    fn parse(text: &str) -> Result<u32, HandlerError> {
        Ok(text.parse::<u32>()?)
    }
    let refused = parse("seven").unwrap_err();
    assert_eq!(refused.cause(), "invalid digit found in string");
    assert_eq!(refused.to_string(), "invalid digit found in string");
    assert_eq!(
        HandlerError::new("the exporter is down").cause(),
        "the exporter is down"
    );
}

/// A binary with no handler gives its handler child no handler and no hook.
#[test]
fn an_app_without_handlers_has_no_handler_and_no_hook() {
    let app = HandlerChildApp::without_handlers();
    assert!(app.handlers.is_empty());
    assert!(matches!(app.start_hook, ChildStartHook::NoHook));
}

/// The worker's setting builds the span scope of the handler child; a scope that
/// the host built stays as it is.
#[test]
fn the_span_scope_of_the_handler_child_follows_the_worker_setting() {
    use perennial_core_model::worker_manifest::WorkerEndedSpans;
    use perennial_core_operations::client_calls::config::OtlpEndpointText;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let no_spans = span_scope_of(
        &runtime,
        HandlerSpanSource::WorkerSetting,
        &WorkerEndedSpans::NoSpans,
    )
    .unwrap();
    assert!(matches!(no_spans, EndedSpanScope::NoSpans));

    let endpoint = OtlpEndpointText::new("http://127.0.0.1:1/v1/traces".to_owned()).unwrap();
    let make_spans = span_scope_of(
        &runtime,
        HandlerSpanSource::WorkerSetting,
        &WorkerEndedSpans::MakeSpans { endpoint },
    )
    .unwrap();
    assert!(matches!(make_spans, EndedSpanScope::MakeSpans(_)));

    let host_scope = span_scope_of(
        &runtime,
        HandlerSpanSource::Scope(EndedSpanScope::NoSpans),
        &WorkerEndedSpans::MakeSpans {
            endpoint: OtlpEndpointText::new("http://127.0.0.1:1/v1/traces".to_owned()).unwrap(),
        },
    )
    .unwrap();
    assert!(matches!(host_scope, EndedSpanScope::NoSpans));
    runtime.shutdown_background();
}

/// A run frame is not a frame of a handler child: the service ends with the
/// bad-frame end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_frame_ends_the_service_as_a_bad_frame() {
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let writer = FrameWriter::start(ours, 8, ProcessExit::Standard).unwrap();
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("slots".to_owned(), ignore_event_blocking)
        .unwrap();
    let running = set.start(roomy()).unwrap();
    let (parent, mut frames) = tokio::sync::mpsc::channel(8);
    parent
        .send(ParentFrame::Run {
            run: super::cancel_tests::run_frame(Uuid::from_u128(1), time()),
            run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
        })
        .await
        .unwrap();
    let times = HandlerChildTimes {
        stats_every: Duration::from_secs(60),
        ..HandlerChildTimes::CHILD
    };
    let end = serve_handlers(running, &EndedSpans::none(), writer, &mut frames, times).await;
    assert_eq!(end, ServeEnd::BadParentFrame);
}

/// A cancel frame names no run of a handler child: it is ignored, and the
/// stop frame after it still ends the service.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_frame_is_ignored_and_the_stop_after_it_ends_the_service() {
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let writer = FrameWriter::start(ours, 8, ProcessExit::Standard).unwrap();
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("slots".to_owned(), ignore_event_blocking)
        .unwrap();
    let running = set.start(roomy()).unwrap();
    let (parent, mut frames) = tokio::sync::mpsc::channel(8);
    parent
        .send(ParentFrame::CancelRun {
            target: crate::worker::executor::protocol::CancelTarget::Isolated {
                task_id: Uuid::from_u128(1),
            },
            cause: crate::worker::executor::protocol::CancelRunCause::Operator,
        })
        .await
        .unwrap();
    parent.send(ParentFrame::Stop).await.unwrap();
    let times = HandlerChildTimes {
        stats_every: Duration::from_secs(60),
        ..HandlerChildTimes::CHILD
    };
    let end = serve_handlers(running, &EndedSpans::none(), writer, &mut frames, times).await;
    assert_eq!(end, ServeEnd::Stopped);
}

/// An event that does not decode is skipped and logged once, and the next
/// event of the same frame reaches its handler.
#[tokio::test]
async fn an_event_that_does_not_decode_is_skipped_and_logged_and_the_next_event_is_delivered() {
    let capture = perennial_core_store::test_support::LogCapture::new();
    let _default = capture.set_default();
    let (ours, _theirs) = UnixStream::pair().unwrap();
    let writer = FrameWriter::start(ours, 8, ProcessExit::Standard).unwrap();
    let (slots_seen, slots) = channel::<u32>();
    let mut set = EventHandlerSet::new();
    set.add_blocking::<FeedNotice>("slots".to_owned(), move |event| {
        let _sent = slots_seen.send(number_of(&event));
        Ok(())
    })
    .unwrap();
    let running = set.start(roomy()).unwrap();
    let good = WireEvent::of(&AnyEvent::from(task_ended(5))).unwrap();
    let body = format!(r#"[["NoSuchEvent"],{}]"#, good.as_str());
    let frame = match crate::worker::executor::protocol::decode_parent_frame(
        br#"{"kind":"events"}"#,
        body.into_bytes(),
    ) {
        Ok(ParentFrame::Events(frame)) => frame,
        other => panic!("expected an events frame, got {other:?}"),
    };
    let (parent, mut frames) = tokio::sync::mpsc::channel(8);
    parent.send(ParentFrame::Events(frame)).await.unwrap();
    parent.send(ParentFrame::Stop).await.unwrap();
    let times = HandlerChildTimes {
        stats_every: Duration::from_secs(60),
        drain: WAIT,
        last_stats: WAIT,
    };
    let end = serve_handlers(running, &EndedSpans::none(), writer, &mut frames, times).await;
    assert_eq!(end, ServeEnd::Stopped);
    let delivered = tokio::task::spawn_blocking(move || next(&slots))
        .await
        .unwrap();
    assert_eq!(delivered, 5);
    let lines = capture.lines_starting(
        tracing::Level::ERROR,
        "an event of an events frame does not decode",
    );
    assert_eq!(lines.len(), 1, "{lines:?}");
}

/// The events of a frame are checked as strict JSON: a body with `NaN`, and
/// a body with a repeated key, are not an events frame.
#[test]
fn an_events_frame_body_that_the_strict_parser_refuses_is_not_json() {
    for body in [
        br#"[["FeedNotice",NaN]]"#.as_slice(),
        br#"[["FeedNotice",{"a":1,"a":2}]]"#.as_slice(),
    ] {
        let refused = crate::worker::executor::protocol::decode_parent_frame(
            br#"{"kind":"events"}"#,
            body.to_vec(),
        );
        assert!(
            matches!(
                refused,
                Err(
                    crate::worker::executor::protocol::ParentFrameRefusal::Malformed(
                        crate::worker::executor::protocol::MalformedFrame::EventsBodyNotJson(_)
                    )
                )
            ),
            "{}: {refused:?}",
            String::from_utf8_lossy(body)
        );
    }
}

/// What a handler child that boots from a socket writes, read from the
/// parent end: the frames that arrived, until the socket holds no more.
fn frames_written(parent: &UnixStream) -> Vec<ChildFrame> {
    parent
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut reader = FrameReader::new();
    let mut stream = parent;
    let mut frames = Vec::new();
    while let Ok(raw) = read_frame(&mut stream, &mut reader) {
        frames.push(decode_child_frame(&raw.meta, raw.body).unwrap());
    }
    frames
}

/// The bytes of the parent frames `frames`, one after the other.
fn parent_bytes(frames: &[ParentFrame]) -> Vec<u8> {
    frames
        .iter()
        .flat_map(|frame| {
            crate::worker::executor::protocol::encode_parent_frame(frame)
                .unwrap()
                .to_bytes()
        })
        .collect()
}

/// Boot a handler child on a socket whose parent end holds `frames`
/// already, and serve it. `app_of` builds the app with a view of the parent
/// end. Both ends stay open for the life of the process: a core thread of the
/// child ends the process when it reads the end of a closed socket.
fn boot_on_a_socket_with(
    app_of: impl FnOnce(&UnixStream) -> HandlerChildApp,
    frames: &[ParentFrame],
) -> (ChildHostExit, &'static UnixStream) {
    use std::io::Write;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (ours, theirs) = UnixStream::pair().unwrap();
    let app = app_of(&theirs);
    let mut parent = &theirs;
    parent.write_all(&parent_bytes(frames)).unwrap();
    let exit = boot_and_serve_handlers_on(
        &runtime,
        app,
        &perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        &ours,
        FrameReader::new(),
        ProcessExit::Standard,
    );
    std::mem::forget(ours);
    runtime.shutdown_background();
    // Never closed: the control thread of the child exits the process when
    // it reads the end of the socket.
    (exit, Box::leak(Box::new(theirs)))
}

/// The child runs its start hook before it writes anything, sends the ready
/// frame, serves the events, and stops with exit 0; the last stats frame
/// counts the one error of the handler.
#[test]
fn the_handler_child_boots_runs_the_hook_serves_and_stops() {
    use std::io::Read;
    let hook_calls = Arc::new(Mutex::new(Vec::new()));
    let (exit, parent) = boot_on_a_socket_with(
        |parent| {
            let peer = parent.try_clone().unwrap();
            let calls = Arc::clone(&hook_calls);
            let hook = NamedChildStartHook {
                name: "hook".to_owned(),
                start: Box::new(move |_facts| -> ChildStartFuture {
                    Box::pin(async move {
                        // Nothing came from the child before its hook ran.
                        peer.set_nonblocking(true).unwrap();
                        let mut byte = [0_u8; 1];
                        let read = (&peer).read(&mut byte);
                        peer.set_nonblocking(false).unwrap();
                        let kind = read.map(|_| ()).map_err(|error| error.kind());
                        calls.lock().unwrap().push(kind);
                        Ok(())
                    })
                }),
            };
            let mut handlers = EventHandlerSet::new();
            handlers
                .add_blocking::<FeedNotice>("slots".to_owned(), |_event| {
                    Err(HandlerError::new("the claim was not written"))
                })
                .unwrap();
            HandlerChildApp {
                handlers,
                start_hook: ChildStartHook::Run(vec![hook]),
                ended_spans: HandlerSpanSource::Scope(EndedSpanScope::NoSpans),
            }
        },
        &[
            ParentFrame::Events(events_frame(&[AnyEvent::from(task_ended(1))])),
            ParentFrame::Stop,
        ],
    );

    assert_eq!(exit, ChildHostExit::Stopped);
    assert_eq!(exit.exit_code(), 0);
    assert_eq!(
        *hook_calls.lock().unwrap(),
        vec![Err(std::io::ErrorKind::WouldBlock)],
        "the hook ran once, before the child wrote a byte"
    );
    let written = frames_written(parent);
    assert!(
        matches!(written.first(), Some(ChildFrame::Ready(_))),
        "{written:?}"
    );
    let Some(ChildFrame::HandlerStats(last)) = written.last() else {
        panic!("the last frame is a stats frame: {written:?}");
    };
    assert_eq!(last.handlers.handlers(), [counts("slots", 1, 0)]);
}

/// A child with no handler sends ready, takes an event, stops with exit 0,
/// and its last stats frame names no handler.
#[test]
fn a_handler_child_with_no_handler_serves_and_stops() {
    let (exit, parent) = boot_on_a_socket_with(
        |_parent| HandlerChildApp::without_handlers(),
        &[
            ParentFrame::Events(events_frame(&[AnyEvent::from(task_ended(1))])),
            ParentFrame::Stop,
        ],
    );
    assert_eq!(exit, ChildHostExit::Stopped);
    assert_eq!(exit.exit_code(), 0);
    let written = frames_written(parent);
    assert!(
        matches!(written.first(), Some(ChildFrame::Ready(_))),
        "{written:?}"
    );
    let Some(ChildFrame::HandlerStats(last)) = written.last() else {
        panic!("the last frame is a stats frame: {written:?}");
    };
    assert!(last.handlers.handlers().is_empty(), "{last:?}");
}

/// A start hook that fails ends the boot before the ready frame: the parent
/// gets the report with the cause of the hook and no other frame, and the
/// exit is the hook-failed code.
#[test]
fn a_failed_start_hook_of_the_handler_child_is_reported_in_place_of_the_ready_frame() {
    let failing = NamedChildStartHook {
        name: "exporter".to_owned(),
        start: Box::new(|_facts| -> ChildStartFuture {
            Box::pin(async {
                Err(ChildHookFailure {
                    cause: "the exporter did not start".to_owned(),
                })
            })
        }),
    };
    let app = HandlerChildApp {
        handlers: EventHandlerSet::new(),
        start_hook: ChildStartHook::Run(vec![failing]),
        ended_spans: HandlerSpanSource::Scope(EndedSpanScope::NoSpans),
    };
    let (exit, parent) = boot_on_a_socket_with(|_parent| app, &[]);
    assert_eq!(exit, ChildHostExit::ChildHookFailed);
    assert_eq!(
        frames_written(parent),
        [ChildFrame::BootFailed(BootFailedFrame {
            cause: ReportedBootCause::StartHookFailed,
            error_name: BootErrorName::cut("StartHookFailed"),
            detail: BootDetail::cut("it returned an error: the exporter did not start"),
        })]
    );
}
