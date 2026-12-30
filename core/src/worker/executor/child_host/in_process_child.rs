//! A task child in the process of its parent: the child of a test runtime.
//!
//! [`InProcessChild`] runs the serve loop of a child of its kind, with one
//! seat, on a tokio runtime of its own ([`ChildRuntime`]). So the seat, the
//! deadline, the stop, the cancel grace, the latch of the end path and the
//! calls of a body are the code of a child process. Three parts of a child
//! process are not here, because each of them ends its process: the control
//! thread, the writer thread and the run lease watch. The frames pass through
//! memory in their place, in the order that the writer thread gives them.
//!
//! The drop of a child stands for the kill of a process. It ends the calls of
//! the bodies, so no later call of them reaches the database, and it ends the
//! runtime, so each async body and each task of the child is dropped. Code that
//! holds its thread, and code that runs on the event loop of a host program,
//! runs on: only the end of a process ends such code.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;

use tokio::runtime::{Handle, Runtime};
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{interval_at, Instant, Interval, MissedTickBehavior};

use super::body_scope::{BodyScope, BodyScopeSource};
use super::event_loop::{EventLoopWatch, WatchPasses};
use super::frame_writer::{FrameWriter, QueuedFrames};
use super::handlers::HandlerChildApp;
use super::host::{
    default_child_runtime_shape, exit_of_serve, ChildHostExit, ChildHostFacts, ChildLogSetup,
};
use super::host_core::HostCoreWatch;
use super::relay::ChildRelay;
use super::run::{ClaimHolder, HostContext};
use super::run_lease::HeldRuns;
use super::seats::{
    serve_isolated, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
    POLL_WATCH_INTERVAL, SEAT_THREAD_NAME,
};
use super::wake_up_seat::WakeUpDatabase;
use crate::host::running_body::wake_up_host::{BodyHosting, SeatThreadRefused, SeatThreads};
use crate::host::AppCode;
use crate::worker::executor::protocol::{AttemptReplyFrame, ChildFrame, ParentFrame};
use crate::worker::executor::supervisor::relay::{Accepted, ChannelRelay, ReplyLine, ReplyNotSent};
use crate::worker::executor::supervisor::{
    Admissions, AttemptRoute, MailboxBound, CHILD_STOP_TIMEOUT,
};
use perennial_core_db::process_runtime::{build_runtime, ProcessRuntimeRefusal};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::process_exit::ProcessExit;

/// The seats of an in-process child: it runs one attempt at a time.
const SEATS: NonZeroUsize = NonZeroUsize::MIN;

/// The parent frames that wait for the serve loop of an in-process child at
/// most. One run gets three: the run, its stop, and the stop of the child.
const PARENT_FRAMES: usize = 4;

/// The host name that the facts of an in-process child give.
const HOSTNAME: &str = "test-runtime-host";

/// The tokio runtime of an in-process child, with the shape of the runtime of
/// a child process.
///
/// It outlives a child whose run ended, for the next child. So work that a
/// body started with plain `tokio::spawn` runs on, as in a child process that
/// takes its next run. Its drop waits for nothing.
pub(in crate::worker::executor) struct ChildRuntime {
    handle: Handle,
    /// `None` only while the runtime is dropped.
    runtime: Option<Runtime>,
}

impl ChildRuntime {
    /// Starts the runtime of a child.
    ///
    /// Errors: [`ProcessRuntimeRefusal::StartFailed`]; nothing runs then.
    pub(in crate::worker::executor) fn start() -> Result<Self, ProcessRuntimeRefusal> {
        let runtime = build_runtime(&default_child_runtime_shape())?;
        Ok(Self {
            handle: runtime.handle().clone(),
            runtime: Some(runtime),
        })
    }
}

impl Drop for ChildRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// What an in-process child gives its parent.
#[derive(Debug)]
pub(in crate::worker::executor) enum FromChild {
    /// A frame about the run of the child.
    Frame(ChildFrame),
    /// The child made more calls at once than its run may make.
    CallsOverBound,
    /// The serve loop ended. A child process ends itself with this exit.
    Exited(ChildHostExit),
}

/// The runtime of a child that its parent stopped after its run.
pub(in crate::worker::executor) enum StoppedChild {
    /// The child stopped, and its runtime takes the next child.
    KeepsItsRuntime(ChildRuntime),
    /// The child did not stop in time, or its serve loop failed: its runtime
    /// ended with it.
    Ended,
}

/// One task child in this process, with one seat. Its drop is its kill. The
/// fields drop in this order: the calls end first, then the frames, then the
/// runtime.
pub(in crate::worker::executor) struct InProcessChild {
    calls: CallsOfChild,
    from_child: QueuedFrames,
    to_child: mpsc::Sender<ParentFrame>,
    blocked_polls: BlockedPolls,
    serve: JoinHandle<TaskServeEnd>,
    runtime: ChildRuntime,
}

impl InProcessChild {
    /// Starts a child of the kind `kind` of the app of `code` on
    /// `runtime`. `route` runs the calls of its bodies, for the runs that
    /// `admissions` holds. Call it inside the runtime of the parent.
    ///
    /// Errors: [`SeatThreadRefused`]; `runtime` ends then.
    pub(in crate::worker::executor) fn start(
        runtime: ChildRuntime,
        kind: ExecutionMode,
        code: Arc<AppCode>,
        route: AttemptRoute,
        admissions: Admissions,
    ) -> Result<Self, SeatThreadRefused> {
        let bound = MailboxBound::for_seats(SEATS).get();
        let (writer, from_child) = FrameWriter::without_thread(bound);
        let relay = ChildRelay::new(writer.clone());
        let context = context_of(code, writer, relay.clone());
        let (serving, blocked_polls) = serving_of(kind)?;
        let (to_child, frames) = mpsc::channel(PARENT_FRAMES);
        let handle = runtime.handle.clone();
        // The serve loop of a child process runs on the main thread of the
        // process, beside the threads of its runtime.
        let serve = runtime
            .handle
            .spawn_blocking(move || handle.block_on(serve_frames(serving, context, frames)));
        Ok(Self {
            calls: CallsOfChild::new(relay, route, admissions),
            from_child,
            to_child,
            blocked_polls,
            serve,
            runtime,
        })
    }

    /// Gives `frame` to the child. A child whose serve loop ended takes none;
    /// [`Self::next`] gives its end.
    pub(in crate::worker::executor) async fn send(&self, frame: ParentFrame) {
        let _serve_loop_ended = self.to_child.send(frame).await;
    }

    /// The next thing that the child gives about its run. A call of a body is
    /// no such thing: it starts here, on a task of the caller's runtime, as in
    /// the parent of a child process. Cancel safe.
    ///
    /// Do not call it again after [`FromChild::Exited`].
    pub(in crate::worker::executor) async fn next(&mut self) -> FromChild {
        loop {
            let frame = tokio::select! {
                biased;
                frame = self.from_child.take() => frame,
                report = self.blocked_polls.next_report() => report,
                ended = &mut self.serve => return FromChild::Exited(exit_of(ended)),
            };
            let ChildFrame::AttemptCall(call) = frame else {
                return FromChild::Frame(frame);
            };
            match self.calls.line.accept(call) {
                Accepted::Started | Accepted::NotAdmitted => {}
                Accepted::Violation(_) => return FromChild::CallsOverBound,
            }
        }
    }

    /// Stops the child after its run ended, as the parent of a child process
    /// does: the stop frame, then a wait for its end of at most
    /// [`CHILD_STOP_TIMEOUT`].
    pub(in crate::worker::executor) async fn stop(self) -> StoppedChild {
        let Self {
            calls,
            from_child,
            to_child,
            blocked_polls: _,
            mut serve,
            runtime,
        } = self;
        let _serve_loop_ended = to_child.send(ParentFrame::Stop).await;
        let ended = tokio::time::timeout(CHILD_STOP_TIMEOUT, &mut serve).await;
        drop(calls);
        drop(from_child);
        match ended {
            Ok(Ok(TaskServeEnd::Stopped)) => StoppedChild::KeepsItsRuntime(runtime),
            Ok(_) | Err(_) => StoppedChild::Ended,
        }
    }
}

/// The exit of a child process whose serve loop ended as `ended`. A serve loop
/// that gave no end panicked: the core of the child stopped. Pure.
fn exit_of(ended: Result<TaskServeEnd, JoinError>) -> ChildHostExit {
    match ended {
        Ok(end) => exit_of_serve(end),
        Err(_no_end) => ChildHostExit::CoreStopped,
    }
}

/// The calls of the bodies of one in-process child: the relay of the child,
/// and the parent side that runs its calls. Its drop ends the link: a call
/// that waits, and each later call, gets no reply.
struct CallsOfChild {
    relay: ChildRelay,
    line: ChannelRelay<RepliesInMemory>,
}

impl CallsOfChild {
    fn new(relay: ChildRelay, route: AttemptRoute, admissions: Admissions) -> Self {
        let replies = RepliesInMemory(relay.clone());
        Self {
            relay,
            line: ChannelRelay::new(route, admissions, replies, std::process::id()),
        }
    }
}

impl Drop for CallsOfChild {
    fn drop(&mut self) {
        self.relay.end();
    }
}

/// The replies of the parent, given to the relay of a child in this process.
#[derive(Clone)]
struct RepliesInMemory(ChildRelay);

impl ReplyLine for RepliesInMemory {
    fn send(
        &self,
        frame: AttemptReplyFrame,
    ) -> Pin<Box<dyn Future<Output = Result<(), ReplyNotSent>> + Send + '_>> {
        self.0.deliver(frame);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// The watch of the polls of an in-process child. In a child process a thread
/// makes its passes; that thread ends only with its process.
enum BlockedPolls {
    /// The child runs no async body on a shared seat.
    NotWatched,
    Watched {
        watch: PollWatch,
        passes: WatchPasses,
        ticks: Interval,
    },
}

impl BlockedPolls {
    fn of(watch: PollWatch) -> Self {
        let mut ticks = interval_at(Instant::now() + POLL_WATCH_INTERVAL, POLL_WATCH_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self::Watched {
            passes: watch.passes(),
            watch,
            ticks,
        }
    }

    /// The report of a poll that holds a thread of the child for too long,
    /// once for a run. The child has one seat, so a pass gives one report at
    /// most. Cancel safe.
    async fn next_report(&mut self) -> ChildFrame {
        match self {
            Self::NotWatched => std::future::pending().await,
            Self::Watched {
                watch,
                passes,
                ticks,
            } => loop {
                let _tick_time = ticks.tick().await;
                if let Some(report) = watch.reports_of_pass(passes).into_iter().next() {
                    return report;
                }
            },
        }
    }
}

/// What the serve loop of a kind of child needs beside the context.
enum Serving {
    Isolated,
    SharedAsync(PollWatch),
    SharedThread(SeatThreads),
}

/// The serving of a child of the kind `kind`, and the watch of its polls.
///
/// Errors: [`SeatThreadRefused`] for a shared thread child.
fn serving_of(kind: ExecutionMode) -> Result<(Serving, BlockedPolls), SeatThreadRefused> {
    Ok(match kind {
        ExecutionMode::Isolated => (Serving::Isolated, BlockedPolls::NotWatched),
        ExecutionMode::SharedAsync => {
            let watch = PollWatch::without_thread(std::time::Instant::now());
            (Serving::SharedAsync(watch.clone()), BlockedPolls::of(watch))
        }
        ExecutionMode::SharedThread => (
            Serving::SharedThread(SeatThreads::start(SEATS, SEAT_THREAD_NAME)?),
            BlockedPolls::NotWatched,
        ),
    })
}

/// The serve loop of a child of the kind of `serving`.
async fn serve_frames(
    serving: Serving,
    context: HostContext,
    mut frames: mpsc::Receiver<ParentFrame>,
) -> TaskServeEnd {
    let seats = SEATS.get();
    match serving {
        Serving::Isolated => Box::pin(serve_isolated(context, &mut frames)).await,
        Serving::SharedAsync(watch) => {
            Box::pin(serve_shared_async(context, watch, &mut frames, seats)).await
        }
        Serving::SharedThread(threads) => {
            Box::pin(serve_shared_thread(context, &mut frames, seats, threads)).await
        }
    }
}

/// The context of the runs of a child of the app of `code`: no database,
/// no host loop, no span, and a claim that a test runtime holds.
fn context_of(code: Arc<AppCode>, writer: FrameWriter, relay: ChildRelay) -> HostContext {
    HostContext {
        code,
        host: Arc::new(ChildHostFacts {
            hostname: HOSTNAME.to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: super::LeaseEndLog::TracingEvent,
            body_scope: BodyScopeSource::Scope(BodyScope::NoScope),
            handler_child: HandlerChildApp::without_handlers(),
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        }),
        body_scope: BodyScope::NoScope,
        writer,
        relay,
        held_runs: HeldRuns::default(),
        wake_ups: WakeUpDatabase::NoDatabase,
        body_hosting: BodyHosting::RuntimeTasks,
        claimed_by: ClaimHolder::TestRuntime,
    }
}
