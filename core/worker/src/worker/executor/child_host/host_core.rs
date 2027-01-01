//! The stop state of the host core: the core of a host program that runs
//! the child host next to its own core (a TypeScript child has the core of
//! its bridge). A panic in a core background task of the host stops that
//! core; the child then ends itself as a Python child does at a refused core
//! call (Python `child_main.end_child_after_core_refusal`):
//!
//! - Before the body of a run starts: no body runs; the run ends as a
//!   worker failure with `child: ends_itself`.
//! - After the body of a run returns: the frame keeps what the body returned
//!   with `child: ends_itself`, so the parent writes that result.
//!
//! The frame says `child: ends_itself` (a `left_work_ended` frame has no
//! such field: the parent retires that child anyway). The child then flushes
//! its frames, logs the cause as its last line, and exits with
//! [`ChildExitCode::CoreStopped`] (80). A shared child ends after the first such
//! frame, as a Python shared child does; its other runs in flight take the
//! crashed-child path.
//!
//! The child ends itself too when the workflow engine of a wake-up panics
//! outside the wake-up's body ([`CoreStopCause::WakeUpEngine`]): it sends
//! no end of that wake-up, flushes its frames, logs the panic as its last
//! line and exits with its own code [`ChildExitCode::EnginePanicked`] (84); the
//! worker settles the wake-up, and every other occupant, by the exit of the
//! child.
//!
//! A shared child whose seat panics outside the body of its task run ends in the
//! same way ([`CoreStopCause::TaskSeat`]), with [`ChildExitCode::CoreStopped`]
//! (80): the run has no end that the child could report, and its seat is never
//! free again.
//!
//! A child in which no body of a run began exits with
//! [`ChildExitCode::DefectBeforeAnyBody`] (86) in place of these codes. Whether
//! one began is read once, when the child starts to end
//! ([`end_after_core_stop`]): the last line names the code that the child exits
//! with, and a body that begins on another seat after the defect is not blamed
//! for it.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::host::exit_of_serve;
use super::seats::{serve_end_of, TaskServeEnd};
use crate::worker::executor::child_host::frame_writer::{Flushed, FrameWriter};
use crate::worker::executor::protocol::body_in_process;
#[cfg(doc)]
use crate::worker::executor::protocol::ChildExitCode;
use perennial_core_durable::host::running_body::wake_up_host::WakeUpEnginePanic;

/// The longest wait for the frames queued before the end of a child whose
/// host core stopped. The frames go to a local socket; the bound keeps a
/// parent that reads nothing from holding the exit.
pub const CORE_STOPPED_FLUSH_BOUND: Duration = Duration::from_secs(1);

/// The first panic of a core background task of the host: what failed, and
/// why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostCoreStop {
    /// What panicked: the core background task, as the host names it.
    pub subject: String,
    /// Why: the panic message with its source location.
    pub cause: String,
}

/// The state of the host core when the child host reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostCoreState {
    /// The host core takes calls.
    Running,
    /// The host core stopped after the first panic of a core background
    /// task, and refuses every call.
    Stopped(HostCoreStop),
}

/// The read of the host core's state.
pub type HostCoreRead = Arc<dyn Fn() -> HostCoreState + Send + Sync>;

/// Whether the child has a host core whose stop ends it. A Rust binary has
/// none: [`HostCoreWatch::NoHostCore`].
#[derive(Clone)]
pub enum HostCoreWatch {
    /// No core next to the child host: every run serves on.
    NoHostCore,
    /// The host's read of its core. It must return at once and must not
    /// panic; the child host calls it before the body of each run and after
    /// it.
    Host(HostCoreRead),
}

impl HostCoreWatch {
    /// The state of the host core now.
    pub fn read(&self) -> HostCoreState {
        match self {
            Self::NoHostCore => HostCoreState::Running,
            Self::Host(read) => read(),
        }
    }
}

/// Where a run met the stopped host core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CoreStopMoment {
    /// Before the body of the task.
    AtStart(Uuid),
    /// After the body of the task.
    AfterBody(Uuid),
}

impl fmt::Display for CoreStopMoment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AtStart(task_id) => write!(formatter, "At the start of task {task_id}"),
            Self::AfterBody(task_id) => write!(formatter, "After the body of task {task_id}"),
        }
    }
}

/// A run met the stopped host core: the child ends after its frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CoreStopEnd {
    pub stop: HostCoreStop,
    pub(super) moment: CoreStopMoment,
}

impl CoreStopEnd {
    /// The last log line of the child, which exits with `exit_code` (Python
    /// `child_main.end_child_after_core_refusal`). Pure.
    fn line(&self, exit_code: i32) -> String {
        format!(
            "{}: the core of this child stopped after a panic in a core background task ({}: {}); \
             the child ends itself with exit code {exit_code}",
            self.moment, self.stop.subject, self.stop.cause,
        )
    }
}

/// The seat of a task run panicked outside the body of the run, whose own panic
/// is an end of its task: a defect of the core, or of a client that the seat
/// calls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TaskSeatPanic {
    pub task_id: Uuid,
    /// The panic message, or a fixed text for a payload that is not text.
    pub cause: String,
}

/// Why a child ends itself after its queued frames: its core stopped or a seat
/// of a task run panicked ([`TaskServeEnd::CoreStopped`]), or the workflow engine
/// of a wake-up panicked ([`TaskServeEnd::EnginePanicked`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CoreStopCause {
    /// A run met the stopped host core.
    HostCore(CoreStopEnd),
    /// The seat of a task run panicked outside its body. No end of the run was
    /// sent; the worker settles it as an occupant of the exit of the child.
    TaskSeat(TaskSeatPanic),
    /// The workflow engine of a wake-up panicked outside the wake-up's body
    /// (the body's own panic is caught in the engine): a defect of the
    /// core. No end of the wake-up was committed or sent; the worker
    /// settles it as an occupant of the exit of the child.
    WakeUpEngine(WakeUpEnginePanic),
}

impl CoreStopCause {
    /// The last log line of the child, which exits with `exit_code`. Pure.
    pub fn line(&self, exit_code: i32) -> String {
        match self {
            Self::HostCore(end) => end.line(exit_code),
            Self::TaskSeat(panic) => format!(
                "The seat of task {} panicked outside the body of the task ({}); the child ends \
                 itself with exit code {exit_code}",
                panic.task_id, panic.cause,
            ),
            Self::WakeUpEngine(panic) => format!(
                "The workflow engine of the wake-up of workflow run {} (claim generation {}) \
                 panicked outside its body ({}); the child ends itself with exit code {exit_code}",
                panic.workflow_run_id, panic.claim_generation, panic.cause,
            ),
        }
    }
}

/// End the serve of a child that ends itself for `cause`: wait for the
/// frames queued before this call, at most [`CORE_STOPPED_FLUSH_BOUND`],
/// then log the cause with the exit code of the end that this gives.
pub(super) async fn end_after_core_stop(
    writer: &FrameWriter,
    cause: &CoreStopCause,
) -> TaskServeEnd {
    let end = serve_end_of(cause, body_in_process());
    match tokio::time::timeout(CORE_STOPPED_FLUSH_BOUND, writer.flush()).await {
        Ok(Flushed::Written) => {}
        // The writer thread exits the process when its write fails.
        Ok(Flushed::WriterGone) => {}
        Err(_elapsed) => tracing::warn!(
            "the frames of a child whose host core stopped were not written within {} ms; the \
             child exits",
            CORE_STOPPED_FLUSH_BOUND.as_millis(),
        ),
    }
    tracing::error!("{}", cause.line(exit_of_serve(end).exit_code()));
    end
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::executor::protocol::{note_a_body_began, BodyInProcess};

    fn stop() -> HostCoreStop {
        HostCoreStop {
            subject: "thread perennial-log-forwarder".to_owned(),
            cause: "planned panic (at forwarder.rs:9)".to_owned(),
        }
    }

    /// The last line of a child names what failed and the code that the child
    /// exits with: the code of the defect after a body of a run began in it, and
    /// 86 before. A body that begins after the defect changes nothing: the test
    /// process has one.
    #[test]
    fn the_last_line_names_what_failed_and_the_exit_code_on_both_sides_of_the_first_body() {
        note_a_body_began();
        let id = Uuid::from_u128(7);
        let core_stopped_at = |moment| {
            CoreStopCause::HostCore(CoreStopEnd {
                stop: stop(),
                moment,
            })
        };
        for (cause, what_failed, own_code) in [
            (
                core_stopped_at(CoreStopMoment::AtStart(id)),
                format!(
                    "At the start of task {id}: the core of this child stopped after a panic in \
                     a core background task (thread perennial-log-forwarder: planned panic (at \
                     forwarder.rs:9))"
                ),
                80,
            ),
            (
                core_stopped_at(CoreStopMoment::AfterBody(id)),
                format!(
                    "After the body of task {id}: the core of this child stopped after a panic \
                     in a core background task (thread perennial-log-forwarder: planned panic \
                     (at forwarder.rs:9))"
                ),
                80,
            ),
            (
                CoreStopCause::TaskSeat(TaskSeatPanic {
                    task_id: id,
                    cause: "the seat failed".to_owned(),
                }),
                format!(
                    "The seat of task {id} panicked outside the body of the task (the seat failed)"
                ),
                80,
            ),
            (
                CoreStopCause::WakeUpEngine(WakeUpEnginePanic {
                    workflow_run_id: id,
                    claim_generation: 3,
                    cause: "the durable engine failed".to_owned(),
                }),
                format!(
                    "The workflow engine of the wake-up of workflow run {id} (claim generation \
                     3) panicked outside its body (the durable engine failed)"
                ),
                84,
            ),
        ] {
            for (body, exit_code) in [
                (BodyInProcess::OneBegan, own_code),
                (BodyInProcess::NoneBegan, 86),
            ] {
                let end = serve_end_of(&cause, body);
                assert_eq!(exit_of_serve(end).exit_code(), exit_code, "{cause:?}");
                assert_eq!(
                    cause.line(exit_code),
                    format!("{what_failed}; the child ends itself with exit code {exit_code}")
                );
            }
        }
    }

    #[test]
    fn a_child_with_no_host_core_reads_running() {
        assert_eq!(HostCoreWatch::NoHostCore.read(), HostCoreState::Running);
    }

    #[test]
    fn a_host_core_watch_gives_the_host_read() {
        let watch = HostCoreWatch::Host(Arc::new(|| HostCoreState::Stopped(stop())));
        assert_eq!(watch.read(), HostCoreState::Stopped(stop()));
    }

    /// The end of a child whose host core stopped after a body: the frame of
    /// the body goes out first, then the last log line names the moment, the
    /// cause and the exit code.
    #[tokio::test]
    async fn a_core_stop_after_a_body_writes_the_frame_then_logs_the_cause() {
        use std::os::unix::net::UnixStream;

        use crate::worker::executor::protocol::{
            decode_child_frame, ChildFrame, FrameReader, NoLeftWork, ReportedResult, ResultFrame,
            RunEnd,
        };
        use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
        use perennial_core_model::core::reported_work::RssReading;
        use perennial_core_model::process_exit::ProcessExit;
        use perennial_core_store::test_support::LogCapture;

        note_a_body_began();
        let capture = LogCapture::new();
        let _default = capture.set_default();
        let (ours, theirs) = UnixStream::pair().expect("a socket pair");
        theirs
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("a read timeout");
        let writer = FrameWriter::start(ours, 4, ProcessExit::Standard).expect("the writer starts");
        let task_id = Uuid::from_u128(9);
        let cause = CoreStopCause::HostCore(CoreStopEnd {
            stop: stop(),
            moment: CoreStopMoment::AfterBody(task_id),
        });
        writer
            .send(ChildFrame::Result(ResultFrame {
                task_id,
                end: RunEnd::Result(ReportedResult::value(br#"{"ok":1}"#)),
                started_at: perennial_core_model::events::AttemptStart::Reported {
                    started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                },
                rss: RssReading::Unreadable,
                task_loop: NoLeftWork::NoTaskLoop,
                child: ChildAfterFrame::EndsItself,
            }))
            .await;

        let end = end_after_core_stop(&writer, &cause).await;

        assert_eq!(end, TaskServeEnd::CoreStopped(BodyInProcess::OneBegan));
        let mut reader = FrameReader::new();
        let mut parent = &theirs;
        let raw = super::super::link::read_frame(&mut parent, &mut reader)
            .expect("the frame was written");
        match decode_child_frame(&raw.meta, raw.body) {
            Ok(ChildFrame::Result(result)) => {
                assert_eq!(result.task_id, task_id);
                assert_eq!(result.child, ChildAfterFrame::EndsItself);
                assert!(matches!(result.end, RunEnd::Result(_)), "{result:?}");
            }
            other => panic!("expected the result of the body, got {other:?}"),
        }
        let lines = capture.lines_starting(
            tracing::Level::ERROR,
            &format!("After the body of task {task_id}: the core of this child stopped"),
        );
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].message.ends_with("exit code 80"), "{lines:?}");
    }
}
