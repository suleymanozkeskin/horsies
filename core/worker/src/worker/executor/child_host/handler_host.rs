//! A Rust child of the `handler` kind: it runs the event handlers of the
//! app and no task (Python: the handler branch of the child program).
//!
//! Boot, after the log setup of the child:
//!
//! 1. the child's runtime;
//! 2. the start hooks of the handler child, each with the facts
//!    [`ChildStartFacts::Handler`] and bounded by
//!    [`CHILD_START_HOOK_BOUND`]; a failure ends the child with exit code
//!    173, and the worker keeps the handler child down and runs on;
//! 3. the thread and the queue of each handler ([`HANDLER_QUEUE_EVENTS`]
//!    events);
//! 4. the writer and the control thread of the socket;
//! 5. the ready frame.
//!
//! Service: each event of an `events` frame is decoded on its own and goes
//! to the queue of each handler. A `worker_ended_span` frame makes the span
//! of an attempt that the worker ended ([`EndedSpans::make`]). The dispatch
//! never waits for a handler or for the database. An event that does not
//! decode is logged and reaches no handler. A `handler_stats` frame goes out
//! every [`HANDLER_STATISTICS_INTERVAL`]. A run frame or a second init frame
//! ends the child with the bad-frame code.
//!
//! Stop frame: the queues close; the handlers get [`HANDLER_DRAIN`] for the
//! events left; the last `handler_stats` frame is written within
//! [`HANDLER_LAST_STATS_BOUND`]; the child exits 0.

use std::io;
use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use tokio::sync::mpsc;

use super::ended_spans::{EndedSpanScope, EndedSpans, HandlerSpanSource};
use super::handlers::{
    HandlerChildApp, HandlerTallies, RunningHandlers, HANDLER_DRAIN, HANDLER_ERROR_LOG_EVERY,
    HANDLER_LAST_STATS_BOUND, HANDLER_QUEUE_EVENTS, HANDLER_STATISTICS_INTERVAL,
};
use super::host::{
    boot_failed, log_no_spans, run_start_hook, shortage_or, start_child_runtime, start_hook_failed,
    AfterHookFailure, ChildHostExit, CHILD_START_HOOK_BOUND,
};
use super::link::{start_control_thread, LeaseIntake};
use super::relay::ReplyIntake;
use super::rss::read_rss;
use super::seats::ServeEnd;
use crate::worker::executor::child_host::frame_writer::{Flushed, FrameWriter};
use crate::worker::executor::protocol::{
    BodyInProcess, ChildFrame, FrameReader, HandlerStatsFrame, ParentFrame, ProcessId, ReadyFrame,
    ReportedBootCause,
};
use crate::worker::otlp::OtlpTraceError;
use perennial_core_model::core::child_start::ChildStartFacts;
use perennial_core_model::events::{decode_event, AnyEvent, EventDecodeError, WireValue};
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::worker_manifest::WorkerEndedSpans;

/// The runtime threads of a handler child: the dispatch of the events, the
/// `handler_stats` frames. The handlers run on threads of their own.
const HANDLER_RUNTIME_THREADS: NonZeroUsize = match NonZeroUsize::new(2) {
    Some(threads) => threads,
    None => panic!("2 is not zero"),
};

/// The frames that a handler child holds in each direction: the parent
/// frames that the control thread read and the dispatch did not take yet,
/// and the child frames that the writer did not write yet.
const HANDLER_CHILD_FRAMES: NonZeroUsize = match NonZeroUsize::new(8) {
    Some(frames) => frames,
    None => panic!("8 is not zero"),
};

/// The times of the service of a handler child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HandlerChildTimes {
    /// The interval of the `handler_stats` frames.
    pub(super) stats_every: Duration,
    /// After the stop frame: the longest wait for the handlers to take the
    /// events of their queues.
    pub drain: Duration,
    /// After the drain: the longest wait for the write of the last
    /// `handler_stats` frame.
    pub(super) last_stats: Duration,
}

impl HandlerChildTimes {
    /// The times of a handler child.
    pub(super) const CHILD: Self = Self {
        stats_every: HANDLER_STATISTICS_INTERVAL,
        drain: HANDLER_DRAIN,
        last_stats: HANDLER_LAST_STATS_BOUND,
    };
}

/// Boot a handler child on `socket`, whose init frame `reader` read, and
/// serve it until the stop frame or the end of the parent. Its writer and
/// control threads end the process through `exit`.
pub(super) fn boot_and_serve_handlers(
    app: HandlerChildApp,
    worker_setting: &WorkerEndedSpans,
    socket: &UnixStream,
    reader: FrameReader,
    exit: ProcessExit,
) -> ChildHostExit {
    let runtime = match start_child_runtime(HANDLER_RUNTIME_THREADS) {
        Ok(runtime) => runtime,
        Err((cause, detail)) => {
            return boot_failed(socket, cause, "RuntimeStartFailed", &detail);
        }
    };
    boot_and_serve_handlers_on(runtime, app, worker_setting, socket, reader, exit)
}

/// [`boot_and_serve_handlers`] on `runtime`, the runtime of the child.
pub(super) fn boot_and_serve_handlers_on(
    runtime: &tokio::runtime::Runtime,
    app: HandlerChildApp,
    worker_setting: &WorkerEndedSpans,
    socket: &UnixStream,
    reader: FrameReader,
    exit: ProcessExit,
) -> ChildHostExit {
    let HandlerChildApp {
        handlers,
        start_hook,
        ended_spans,
    } = app;
    let ended_spans = match span_scope_of(runtime, ended_spans, worker_setting) {
        Ok(scope) => scope,
        Err(error) => {
            log_no_spans(&error);
            EndedSpanScope::NoSpans
        }
    };
    if let Err(failed) = run_start_hook(
        runtime,
        start_hook,
        ChildStartFacts::Handler,
        CHILD_START_HOOK_BOUND,
        AfterHookFailure::HandlerChildStaysDown,
    ) {
        return start_hook_failed(socket, &failed);
    }
    let running = match handlers.start(HANDLER_QUEUE_EVENTS) {
        Ok(running) => running,
        Err(failed) => {
            let cause = shortage_or(&failed.error, ReportedBootCause::ThreadStartRefused);
            return boot_failed(socket, cause, "ThreadStartFailed", &failed.to_string());
        }
    };
    let (writer, mut frames) = match start_links(socket, reader, exit) {
        Ok(links) => links,
        Err(error) => {
            let cause = shortage_or(&error, ReportedBootCause::ThreadStartRefused);
            return boot_failed(socket, cause, "ThreadStartFailed", &error.to_string());
        }
    };
    let pid = ProcessId::new(std::process::id())
        .expect("the OS gives a process a pid from 1 to the largest pid_t");
    writer.send_blocking(ChildFrame::Ready(ReadyFrame {
        pid,
        rss: read_rss(),
    }));
    let ended_spans = EndedSpans::of_this_process(ended_spans);
    let end = runtime.block_on(serve_handlers(
        running,
        &ended_spans,
        writer,
        &mut frames,
        HandlerChildTimes::CHILD,
    ));
    // The process runtime is never shut down: the binary exits with the
    // code, so a handler that still runs does not hold the exit.
    match end {
        ServeEnd::Stopped => ChildHostExit::Stopped,
        // A handler child runs no body of a run.
        ServeEnd::BadParentFrame => ChildHostExit::BadParentFrame(BodyInProcess::NoneBegan),
        ServeEnd::ParentGone => ChildHostExit::ParentGone,
    }
}

/// The span scope of the handler child: the scope of the host, or the one
/// that `worker_setting` (the init frame) describes. The exporter starts on
/// `runtime`.
///
/// Errors: [`OtlpTraceError`] when the exporter of the worker's endpoint
/// cannot be built. The child then makes no span ([`log_no_spans`]).
pub(super) fn span_scope_of(
    runtime: &tokio::runtime::Runtime,
    source: HandlerSpanSource,
    worker_setting: &WorkerEndedSpans,
) -> Result<EndedSpanScope, OtlpTraceError> {
    match source {
        HandlerSpanSource::Scope(scope) => Ok(scope),
        HandlerSpanSource::WorkerSetting => {
            let _entered = runtime.enter();
            EndedSpanScope::from_manifest(worker_setting)
        }
    }
}

/// Start the writer thread and the control thread of `socket`; both end the
/// process through `exit`.
fn start_links(
    socket: &UnixStream,
    reader: FrameReader,
    exit: ProcessExit,
) -> io::Result<(FrameWriter, mpsc::Receiver<ParentFrame>)> {
    let writer = FrameWriter::start(
        socket.try_clone()?,
        HANDLER_CHILD_FRAMES.get(),
        exit.clone(),
    )?;
    let frames = start_control_thread(
        socket.try_clone()?,
        reader,
        HANDLER_CHILD_FRAMES.get(),
        exit,
        LeaseIntake::HandOnAll,
        ReplyIntake::NotServed,
    )?;
    Ok((writer, frames))
}

/// Serve a ready handler child: the events of the parent frames go to the
/// handlers of `running`, a `worker_ended_span` frame makes a span through
/// `ended_spans`, and a `handler_stats` frame goes out each
/// `times.stats_every`, until the stop frame, the end of the control thread
/// or a frame that a handler child does not take. After the stop frame the
/// handlers get `times.drain`, and the last `handler_stats` frame is
/// written within `times.last_stats`.
pub(super) async fn serve_handlers(
    running: RunningHandlers,
    ended_spans: &EndedSpans,
    writer: FrameWriter,
    frames: &mut mpsc::Receiver<ParentFrame>,
    times: HandlerChildTimes,
) -> ServeEnd {
    let tallies = running.tallies();
    let stats = tokio::spawn(send_stats_every(
        writer.clone(),
        Counts {
            tallies: tallies.clone(),
        },
        times.stats_every,
    ));
    let end = dispatch_frames(&running, ended_spans, frames).await;
    stats.abort();
    // The task ends at an await, so no stats frame of it follows the last
    // one.
    match stats.await {
        Ok(()) => {}
        Err(joined) if joined.is_panic() => std::panic::resume_unwind(joined.into_panic()),
        Err(_aborted) => {}
    }
    match end {
        ServeEnd::Stopped => {
            let _drained = running.stop(times.drain).await;
            let counts = Counts { tallies };
            send_last_stats(&writer, &counts, times.last_stats).await;
            ServeEnd::Stopped
        }
        ServeEnd::BadParentFrame | ServeEnd::ParentGone => end,
    }
}

/// Take the parent frames until the stop frame, the end of the control
/// thread, or a frame that a handler child does not take. Each decoded
/// event goes to the handlers; each span frame makes its span.
async fn dispatch_frames(
    running: &RunningHandlers,
    spans: &EndedSpans,
    frames: &mut mpsc::Receiver<ParentFrame>,
) -> ServeEnd {
    let mut undecoded: u64 = 0;
    loop {
        match frames.recv().await {
            None => return ServeEnd::ParentGone,
            Some(ParentFrame::Stop) => return ServeEnd::Stopped,
            Some(ParentFrame::Events(frame)) => {
                for text in frame.events.events() {
                    match decode_wire_event(text) {
                        Ok(event) => running.offer(&event),
                        Err(refusal) => {
                            undecoded = undecoded.saturating_add(1);
                            log_undecoded(undecoded, &refusal);
                        }
                    }
                }
            }
            Some(ParentFrame::WorkerEndedSpan(frame)) => {
                let _step = spans.make(&frame);
            }
            Some(ParentFrame::CancelRun { target, .. }) => {
                // A handler child runs no task: the cancel names no run here.
                tracing::debug!(
                    cancel = ?target,
                    "the handler child got a cancel_run; it runs no task, so the cancel is ignored",
                );
            }
            Some(
                ParentFrame::Init(_)
                | ParentFrame::Run { .. }
                | ParentFrame::SharedRun { .. }
                | ParentFrame::RunWakeUp { .. }
                | ParentFrame::SharedRunWakeUp { .. }
                | ParentFrame::WakeUpLingerWake { .. }
                | ParentFrame::SuspendLingerNow { .. }
                | ParentFrame::CancelWakeUp { .. }
                | ParentFrame::AttemptReply(_)
                | ParentFrame::RunLease(_),
            ) => {
                tracing::error!(
                    "the handler child got an init, a run or a run lease frame, which it does \
                     not take; it exits",
                );
                return ServeEnd::BadParentFrame;
            }
        }
    }
}

/// Why one event of an `events` frame reaches no handler.
#[derive(Debug, thiserror::Error)]
pub(super) enum UndecodedEvent {
    /// The text of the event is not JSON. The frame decoder checked the
    /// body, so this is a defect of the sender.
    #[error("the event is not JSON: {0}")]
    NotJson(String),
    /// The event is not an event of this contract version.
    #[error(transparent)]
    Refused(EventDecodeError),
}

/// The event of the wire text `text` of one event of an `events` frame.
/// Pure.
///
/// Errors: [`UndecodedEvent`].
pub(super) fn decode_wire_event(text: &str) -> Result<AnyEvent, UndecodedEvent> {
    let wire: WireValue =
        serde_json::from_str(text).map_err(|error| UndecodedEvent::NotJson(error.to_string()))?;
    decode_event(&wire).map_err(UndecodedEvent::Refused)
}

fn log_undecoded(count: u64, refusal: &UndecodedEvent) {
    match count == 1 || count.is_multiple_of(HANDLER_ERROR_LOG_EVERY) {
        true => tracing::error!(
            undecoded = count,
            "an event of an events frame does not decode, so no handler gets it ({count} so far; \
             one line per {HANDLER_ERROR_LOG_EVERY}): {refusal}",
        ),
        false => {}
    }
}

/// The totals that a `handler_stats` frame carries: those of each handler.
struct Counts {
    tallies: HandlerTallies,
}

/// The `handler_stats` frame of `counts` now.
fn stats_frame(counts: &Counts) -> ChildFrame {
    ChildFrame::HandlerStats(HandlerStatsFrame {
        handlers: counts.tallies.counts(),
        rss: read_rss(),
    })
}

/// Send a `handler_stats` frame of `counts` each `every`, the first one
/// `every` after the start. Runs until it is aborted.
async fn send_stats_every(writer: FrameWriter, counts: Counts, every: Duration) {
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let _tick = ticks.tick().await;
        writer.send(stats_frame(&counts)).await;
    }
}

/// Write the last `handler_stats` frame of `counts`, at most `bound`.
async fn send_last_stats(writer: &FrameWriter, counts: &Counts, bound: Duration) {
    let written = tokio::time::timeout(bound, async {
        writer.send(stats_frame(counts)).await;
        writer.flush().await
    })
    .await;
    match written {
        Ok(Flushed::Written) => {}
        // The writer thread exits the process when its write fails.
        Ok(Flushed::WriterGone) => {}
        Err(_elapsed) => tracing::warn!(
            "the last handler_stats frame was not written within {:.1}s; the handler child \
             exits",
            bound.as_secs_f64(),
        ),
    }
}
