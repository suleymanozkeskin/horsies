//! The entry of child mode: boot, report ready, serve, and name the exit
//! code (Python `core/worker/child_main.py`).

use std::future::Future;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::Arc;
use std::time::Duration;

use super::args::{ChildArgs, CHILD_MODE_ARGUMENT};
use super::body_scope::{BodyScope, BodyScopeSource};
use super::event_loop::{EventLoopWatch, HostLoopWatched};
use super::handler_host::boot_and_serve_handlers;
use super::handlers::HandlerChildApp;
use super::host_core::HostCoreWatch;
use super::link::{read_frame, start_control_thread, write_frame, LeaseIntake, ReadEnd};
use super::panic::{install_panic_hook, CatchPanic};
use super::relay::{ChildRelay, ReplyIntake};
use super::rss::read_rss;
use super::run::{ClaimHolder, HostContext};
use super::run_lease::{start_lease_watch, HeldRuns, LeaseEndLog, RunLeaseClock};
use super::seats::{
    serve_isolated, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
    SEAT_THREAD_NAME,
};
use super::stop_signals::keep_running_at_stop_signals;
use super::wake_up_seat::{open_wake_up_database, StepConnections, WakeUpDatabase};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    body_in_process, decode_parent_frame, BodyInProcess, BootDetail, BootErrorName,
    BootFailedFrame, ChildConnection, ChildExitCode, ChildFrame, ChildKind, ChildLogLevel,
    ChildPool, ChildProgram, DefectExit, FrameReader, InitFrame, IsolatedChild, ParentFrame,
    ParentFrameRefusal, ProcessId, ReadyFrame, ReportedBootCause, ServerSessions, SharedAsyncChild,
    SharedThreadChild, StartHookLimit,
};
use crate::worker::executor::supervisor::MailboxBound;
use crate::worker::otlp::OtlpTraceError;
use perennial_core_db::db::{Growth, IntervalShare, KeptOpen, NeedRule};
use perennial_core_db::process_runtime::{
    process_runtime, shape_process_runtime, OsErrorCode, ProcessRuntimeRefusal, RuntimeShape,
    ShapeOutcome, ThreadStart,
};
use perennial_core_durable::host::running_body::wake_up_host::{
    BodyHosting, SeatThreadRefused, SeatThreads,
};
use perennial_core_durable::host::AppCode;
use perennial_core_model::core::boot_failure::ShortageErrno;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::{AsyncSeats, MemoryLimit, ThreadSeats};
use perennial_core_model::core::child_start::{
    ChildHookFailure, ChildStartFacts, ChildStartFuture, ChildStartHook, NamedChildStartHook,
};
use perennial_core_model::core::config::child_sizing::{
    shared_async_connections_opened_at_once, SHARED_ASYNC_POOL_GROW_SHARE_PARTS,
    SHARED_ASYNC_POOL_INTERVAL, SHARED_ASYNC_POOL_INTERVALS_BEFORE_SHRINK,
    SHARED_ASYNC_POOL_SHRINK_SHARE_PARTS,
};
use perennial_core_model::core::config::{PostgresConfig, SessionDatabase};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::served_app::{served_app_refusal, ServedApp};
use perennial_core_model::manifest::PoolRecycle;
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::worker_manifest::WorkerEndedSpans;
use perennial_core_operations::client_calls::attempt::AttemptAppFacts;
use perennial_core_operations::client_calls::process_role::mark_process_runs_task_bodies;
use perennial_core_operations::operations::wire::operation::BuildFacts;

/// The longest wait for the init frame (Python `INIT_FRAME_TIMEOUT_S`).
const INIT_FRAME_TIMEOUT: Duration = Duration::from_secs(30);
/// Runtime threads of a child whose runtime polls at most one body: an isolated
/// child, a shared thread child, and a shared async child whose bodies run on the
/// event loop of the host program. The runtime then carries the frames and the
/// connections of the child: waits, and little work.
///
/// At least two: an async body that blocks its thread leaves one thread for the
/// frames of the worker and for the batch task of the span exporter. No more: two
/// threads gave the same latency of a call as eight
/// ([`PRODUCER_WORKER_THREADS`](perennial_core_db::process_runtime::PRODUCER_WORKER_THREADS)),
/// and each child of a worker starts its own.
const SMALL_RUNTIME_THREADS: usize = 2;
const _: () = assert!(
    SMALL_RUNTIME_THREADS >= 2,
    "an async body that blocks its thread leaves one runtime thread for the frames"
);
/// Not a name that begins with `perennial-child-`: Linux keeps 15 bytes of a
/// thread name, and those of the other threads of a child are the same there.
const RUNTIME_THREAD_NAME: &str = "perennial-tasks";
const _: () = assert!(
    RUNTIME_THREAD_NAME.len() <= 15,
    "Linux keeps 15 bytes of a thread name"
);
/// The most threads of the blocking pool of a child runtime (tokio's
/// default).
const CHILD_MAX_BLOCKING_THREADS: NonZeroUsize = match NonZeroUsize::new(512) {
    Some(threads) => threads,
    None => panic!("512 is not zero"),
};
/// The checkout wait of the child's pool, in seconds (Python
/// `CHILD_POOL_CONNECTION_WAIT_S`).
pub(crate) const CHILD_POOL_CHECKOUT_WAIT_SECONDS: u32 = 30;
/// The age at which the child's pool replaces a connection (Python
/// `CHILD_POOL_MAX_LIFETIME_S`).
const CHILD_POOL_MAX_AGE: PoolRecycle = PoolRecycle::after_seconds(300);
/// The longest run of each start hook of a handler child (Python
/// `CHILD_HOOK_TIMEOUT_SECONDS`). A task child takes the time limit of its
/// init frame.
pub const CHILD_START_HOOK_BOUND: Duration = Duration::from_secs(10);

/// What a worker binary gives its child mode: the code of its app and the
/// facts of the host program.
pub struct ChildApp {
    /// The code of the app: its tasks, the workflow code and the value codec
    /// of the wake-ups, and the start hooks of a task child.
    pub code: AppCode,
    /// The facts of the host program that runs the child.
    pub host: ChildHostFacts,
}

/// The facts of the host program of a child: what it is called and how it
/// ends the process. None of them is code of the app.
pub struct ChildHostFacts {
    /// The host name written with each start.
    pub hostname: String,
    /// What the child does with the log level of its init frame.
    pub log_setup: ChildLogSetup,
    /// How a task child writes why it ends when the lease of its runs ended.
    /// A handler child does not read it: it holds no run.
    pub lease_end_log: LeaseEndLog,
    /// What the child does around each task body: nothing, or the span that
    /// the client opens for the run ([`super::BodySpans`]), or the span that
    /// the setting of the worker describes ([`BodyScopeSource`]).
    pub body_scope: BodyScopeSource,
    /// What a handler child runs: the app's event handlers and the start
    /// hooks of the handler child. A task child reads neither. The handlers
    /// are not part of `AppCode`: `on_notice` registers them after create.
    pub handler_child: HandlerChildApp,
    /// The loops whose block a task child reports: the Rust runtime only,
    /// or also the host program's own event loop. A shared async child
    /// watches the host loop next to its Rust polls; a shared thread child
    /// watches it for its main thread; an isolated child and a handler
    /// child watch no loop.
    pub event_loop: EventLoopWatch,
    /// How the child's control and writer threads end the process: at the
    /// end of the parent and at a bad parent frame. A Rust binary gives
    /// [`ProcessExit::Standard`].
    pub exit: ProcessExit,
    /// The host core whose stop ends a task child: none, or the host's read
    /// of its core ([`HostCoreWatch`]). A Rust binary gives
    /// [`HostCoreWatch::NoHostCore`]. A handler child does not read it.
    pub host_core: HostCoreWatch,
    /// The app that the program of this child serves
    /// ([`perennial_core::client::ClientCore::served_app`]). A child that serves
    /// another app than its worker reports a failed boot and takes no work.
    pub served_app: ServedApp,
}

/// What a child does with the log level of its init frame (the worker's
/// `--log-level`), before its boot. Records before the init frame (a bad
/// socket, a frame that is not an init frame) reach only a subscriber that
/// the binary installed before child mode.
pub enum ChildLogSetup {
    /// The binary keeps its own log setup, or none.
    NoSetup,
    /// Called once with the level, before the boot: the binary installs its
    /// subscriber at that level. It must not fail: a setup that cannot
    /// install keeps the logs it has.
    Install(Box<dyn FnOnce(ChildLogLevel) + Send + Sync>),
}

/// The start facts of a task child of `kind`. The handler host gives
/// [`ChildStartFacts::Handler`] itself. Pure.
fn task_start_facts(kind: TaskChild) -> ChildStartFacts {
    match kind {
        TaskChild::Isolated(_) => ChildStartFacts::Isolated,
        TaskChild::SharedAsync(child) => ChildStartFacts::SharedAsync { seats: child.seats },
        TaskChild::SharedThread(child) => ChildStartFacts::SharedThread {
            seats: child.seats,
            recycle_above: child.recycle_above,
        },
    }
}

/// How a child ends. The binary exits with [`Self::exit_code`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildHostExit {
    /// The stop frame came: exit 0.
    Stopped,
    ParentGone,
    /// The worker sent a frame that does not fit: exit 72, or 86 when no body of a
    /// run began in the child before the frame.
    BadParentFrame(BodyInProcess),
    BadArguments,
    /// After a `boot_failed` frame that names the cause.
    BootFailed,
    ProtocolMismatch,
    /// The start hook failed, panicked or ran past its bound: exit 173,
    /// after a `boot_failed` frame that names the cause.
    ChildHookFailed,
    /// The core of the child stopped: a run met the stopped host core
    /// ([`HostCoreWatch`]), or the seat of a run panicked outside its body; the
    /// frames queued before are written: exit 80, or 86 when no body of a run
    /// began in the child before.
    CoreStopped(BodyInProcess),
    /// The workflow engine of a wake-up panicked outside its body; the
    /// frames queued before are written: exit 84, or 86 when no body of a run
    /// began in the child before.
    EnginePanicked(BodyInProcess),
    /// The resident memory of the child went above its `recycle_above`
    /// limit: exit 81. The worker recycles the child.
    MemoryLimit,
}

impl ChildHostExit {
    /// The exit status of the child process. Pure.
    pub fn exit_code(self) -> i32 {
        match self {
            Self::Stopped => 0,
            Self::ParentGone => ChildExitCode::ParentGone.code(),
            Self::BadParentFrame(body) => DefectExit::BadParentFrame.exit_code_given(body).code(),
            Self::BadArguments => ChildExitCode::BadArguments.code(),
            Self::BootFailed => ChildExitCode::BootFailed.code(),
            Self::ProtocolMismatch => ChildExitCode::ProtocolMismatch.code(),
            Self::ChildHookFailed => ChildExitCode::ChildHookFailed.code(),
            Self::CoreStopped(body) => DefectExit::CoreStopped.exit_code_given(body).code(),
            Self::EnginePanicked(body) => DefectExit::EnginePanicked.exit_code_given(body).code(),
            Self::MemoryLimit => ChildExitCode::MemoryLimit.code(),
        }
    }
}

/// The command that starts this binary again in child mode. The spawner
/// appends the socket descriptor and the worker pid.
pub fn child_command() -> io::Result<ChildCommand> {
    Ok(ChildCommand {
        program: std::env::current_exe()?,
        args: vec![CHILD_MODE_ARGUMENT.into()],
    })
}

/// Serve as a Rust child until the stop frame or the end of the parent.
/// Code that the binary runs before this call runs in each child too, as a
/// Python child imports the app again. The init frame names the kind: a
/// task child runs task bodies; a handler child runs the app's event
/// handlers (`handler_host`). From here on the process does not end at a stop
/// signal (`stop_signals`): its worker decides when it ends.
///
/// A panic of the host is a defect and no panic of the caller: the host gives
/// [`ChildHostExit::CoreStopped`] then, so each client ends its child with the
/// same code. The panic hook wrote the panic before.
///
/// # Safety
///
/// The descriptor of `args` ([`ChildArgs::socket_fd`]) is the socket that
/// the supervisor passed to this process, and no other code of the process
/// owns it, uses it or closes it while the host runs. The host takes it over:
/// it sets its close-on-exec flag, reads and writes it from its threads, and
/// closes it when it returns. A number that names another descriptor of the
/// process is closed under the code that owns it.
pub unsafe fn run_child_host(app: ChildApp, args: ChildArgs) -> ChildHostExit {
    install_panic_hook();
    // Unwind safety: the host owns what it works on, and nothing reads it after a panic.
    // SAFETY: the contract of this function is the one of `host_to_its_end`.
    let host = AssertUnwindSafe(|| unsafe { host_to_its_end(app, args) });
    match catch_unwind(host) {
        Ok(exit) => exit,
        Err(_panicked) => ChildHostExit::CoreStopped(body_in_process()),
    }
}

/// [`run_child_host`] without the catch of its panics.
///
/// # Safety
///
/// As [`run_child_host`].
unsafe fn host_to_its_end(app: ChildApp, args: ChildArgs) -> ChildHostExit {
    if let Err(error) = keep_running_at_stop_signals() {
        tracing::warn!(
            %error,
            "a stop signal that goes to every process of the worker can end this child ({error})"
        );
    }
    if let Err(exit) = watch_parent(args.worker_pid) {
        return exit;
    }
    let socket = match open_socket(args.socket_fd) {
        Ok(socket) => socket,
        Err(error) => {
            tracing::error!(
                fd = args.socket_fd,
                error = %error,
                "the child socket descriptor is not open: {error}",
            );
            return ChildHostExit::BadArguments;
        }
    };
    let mut reader = FrameReader::new();
    let init = match read_init(&socket, &mut reader) {
        Ok(init) => init,
        Err(exit) => return exit,
    };
    boot_and_serve(app, &socket, reader, &init)
}

/// Linux: die with the worker, and exit at once when it is gone already.
/// Other platforms: exit when the worker is not the parent; the control
/// thread sees the worker's end at the EOF of the socket.
fn watch_parent(worker_pid: ProcessId) -> Result<(), ChildHostExit> {
    #[cfg(target_os = "linux")]
    let death_signal = crate::worker::executor::process_control::die_with_parent;
    #[cfg(not(target_os = "linux"))]
    let death_signal = || Ok(());
    watch_parent_with(worker_pid, death_signal)
}

/// [`watch_parent`] with `death_signal` as the call that makes this process
/// die with its parent. A death signal that the kernel refuses ends nothing,
/// as in the preload program of the Python client: an unusual kernel or a
/// sandbox would otherwise end every child at its start. The child logs one
/// WARN line, and then the check of its parent and the end of its socket to
/// the worker are its guards, as on a platform with no such signal.
///
/// Errors: [`ChildHostExit::ParentGone`] when the worker is not the parent.
fn watch_parent_with(
    worker_pid: ProcessId,
    death_signal: impl FnOnce() -> io::Result<()>,
) -> Result<(), ChildHostExit> {
    if let Err(error) = death_signal() {
        tracing::warn!(
            %error,
            worker_pid = worker_pid.get(),
            "Child pid={}: the kernel refused its parent-death signal ({error}). It does not end \
             at the end of worker pid={}: it ends at the end of its socket to the worker, and it \
             checked its parent once",
            std::process::id(),
            worker_pid.get(),
        );
    }
    match std::os::unix::process::parent_id() == worker_pid.get() {
        true => Ok(()),
        false => Err(ChildHostExit::ParentGone),
    }
}

/// The child end of the socket, close-on-exec so that subprocesses of task
/// code do not hold it open. `fd` is the descriptor of the arguments of
/// [`run_child_host`], whose contract gives this process the socket.
fn open_socket(fd: RawFd) -> io::Result<UnixStream> {
    // SAFETY: fcntl on a descriptor number with integer arguments.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: as above.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the contract of `run_child_host`: the supervisor passed this
    // descriptor to this process as its socket, and nothing else in the
    // process owns it. It is open: F_GETFD above found it.
    Ok(unsafe { UnixStream::from_raw_fd(fd) })
}

/// The end at a first frame that does not fit: no body of a run began before it.
const BAD_FIRST_FRAME: ChildHostExit = ChildHostExit::BadParentFrame(BodyInProcess::NoneBegan);

/// Read the first frame, bounded: it must be the init frame of this
/// protocol version, for a Rust child of any kind.
fn read_init(socket: &UnixStream, reader: &mut FrameReader) -> Result<InitFrame, ChildHostExit> {
    socket
        .set_read_timeout(Some(INIT_FRAME_TIMEOUT))
        .map_err(|_| ChildHostExit::ParentGone)?;
    let mut stream = socket;
    let raw = match read_frame(&mut stream, reader) {
        Ok(raw) => raw,
        Err(ReadEnd::Eof | ReadEnd::Failed) => return Err(ChildHostExit::ParentGone),
        Err(ReadEnd::OverBound(over)) => {
            tracing::error!(error = %over, "Parent sent a frame over the bounds: {over}");
            return Err(BAD_FIRST_FRAME);
        }
    };
    socket
        .set_read_timeout(None)
        .map_err(|_| ChildHostExit::ParentGone)?;
    let init = match decode_parent_frame(&raw.meta, raw.body) {
        Ok(ParentFrame::Init(init)) => init,
        Ok(
            ParentFrame::Run { .. }
            | ParentFrame::SharedRun { .. }
            | ParentFrame::RunWakeUp { .. }
            | ParentFrame::SharedRunWakeUp { .. }
            | ParentFrame::WakeUpLingerWake { .. }
            | ParentFrame::SuspendLingerNow { .. }
            | ParentFrame::CancelWakeUp { .. }
            | ParentFrame::CancelRun { .. }
            | ParentFrame::RunLease(_)
            | ParentFrame::Events(_)
            | ParentFrame::AttemptReply(_)
            | ParentFrame::WorkerEndedSpan(_)
            | ParentFrame::Stop,
        ) => {
            tracing::error!("the first parent frame was not an init frame");
            return Err(BAD_FIRST_FRAME);
        }
        Err(ParentFrameRefusal::ProtocolMismatch(mismatch)) => {
            tracing::error!(
                error = %mismatch,
                "the worker speaks another protocol version: {mismatch}",
            );
            return Err(ChildHostExit::ProtocolMismatch);
        }
        Err(ParentFrameRefusal::Malformed(malformed)) => {
            tracing::error!(error = %malformed, "Parent sent a bad frame: {malformed}");
            return Err(BAD_FIRST_FRAME);
        }
    };
    match init.program {
        ChildProgram::Host => Ok(init),
        ChildProgram::Python(_) => {
            tracing::error!("a host child got the init frame of a Python child");
            Err(BAD_FIRST_FRAME)
        }
    }
}

/// A child kind that runs task bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskChild {
    Isolated(IsolatedChild),
    SharedAsync(SharedAsyncChild),
    SharedThread(SharedThreadChild),
}

/// What the init frame asks this host to boot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostedChild {
    /// A child that runs task bodies.
    Task(TaskChild),
    /// A child that runs the app's event handlers and no task.
    Handler,
}

/// The child that `kind` boots. Pure.
fn hosted_child(kind: ChildKind) -> HostedChild {
    match kind {
        ChildKind::Isolated(child) => HostedChild::Task(TaskChild::Isolated(child)),
        ChildKind::SharedAsync(child) => HostedChild::Task(TaskChild::SharedAsync(child)),
        ChildKind::SharedThread(child) => HostedChild::Task(TaskChild::SharedThread(child)),
        ChildKind::Handler => HostedChild::Handler,
    }
}

/// The cause of an `io::Error` of a boot step: a resource shortage for a
/// clearable errno, else `step_cause`.
pub(super) fn shortage_or(error: &io::Error, step_cause: ReportedBootCause) -> ReportedBootCause {
    let os_error = match error.raw_os_error() {
        Some(code) => OsErrorCode::Code(code),
        None => OsErrorCode::NotAnOsError,
    };
    shortage_of(os_error, step_cause)
}

/// The cause of a boot step that failed with `os_error`: a resource
/// shortage for a clearable errno, else `step_cause`.
fn shortage_of(os_error: OsErrorCode, step_cause: ReportedBootCause) -> ReportedBootCause {
    match os_error {
        OsErrorCode::Code(libc::EMFILE) => {
            ReportedBootCause::ResourceShortage(ShortageErrno::Emfile)
        }
        OsErrorCode::Code(libc::ENFILE) => {
            ReportedBootCause::ResourceShortage(ShortageErrno::Enfile)
        }
        OsErrorCode::Code(libc::ENOMEM) => {
            ReportedBootCause::ResourceShortage(ShortageErrno::Enomem)
        }
        OsErrorCode::Code(libc::EAGAIN) => {
            ReportedBootCause::ResourceShortage(ShortageErrno::Eagain)
        }
        OsErrorCode::Code(_) | OsErrorCode::NotAnOsError => step_cause,
    }
}

/// The shape of a child runtime with `worker_threads` runtime threads: the
/// child's async bodies, its writes and its connections run on it, so the
/// child starts one runtime.
pub fn child_runtime_shape(worker_threads: NonZeroUsize) -> RuntimeShape {
    RuntimeShape {
        worker_threads,
        max_blocking_threads: CHILD_MAX_BLOCKING_THREADS,
        thread_name: RUNTIME_THREAD_NAME,
        on_thread_start: ThreadStart::Nothing,
    }
}

/// The shape of a child runtime before its init frame names its kind: the
/// smallest child shape (an isolated or a shared thread child). A client
/// process that knows it is a child before it imports the app uses this shape
/// from the first call; the child host keeps the shape its kind asks for when
/// no core call ran before it.
pub fn default_child_runtime_shape() -> RuntimeShape {
    let worker_threads =
        NonZeroUsize::new(SMALL_RUNTIME_THREADS).expect("SMALL_RUNTIME_THREADS is not zero");
    child_runtime_shape(worker_threads)
}

/// The runtime of the process, shaped for a child with `worker_threads`
/// runtime threads. A runtime that ran before child mode (code that `main`
/// ran first) is used with the shape it started with.
///
/// Errors: the boot cause and the detail of a runtime that cannot start.
pub(super) fn start_child_runtime(
    worker_threads: NonZeroUsize,
) -> Result<&'static tokio::runtime::Runtime, (ReportedBootCause, String)> {
    let shape = child_runtime_shape(worker_threads);
    match shape_process_runtime(shape) {
        ShapeOutcome::Shaped => {}
        ShapeOutcome::AlreadyRunning => tracing::warn!(
            "the process runtime ran before child mode started; the child runs on it with the \
             shape it started with",
        ),
    }
    match process_runtime() {
        Ok(process) => Ok(process.runtime()),
        Err(ProcessRuntimeRefusal::StartFailed { cause, os_error }) => Err((
            shortage_of(os_error, ReportedBootCause::ThreadStartRefused),
            cause,
        )),
        // A child starts by exec, so it inherits no runtime; a refusal names
        // the defect in the boot report.
        Err(refusal @ ProcessRuntimeRefusal::ForkedAfterStart { .. }) => {
            Err((ReportedBootCause::ThreadStartRefused, refusal.to_string()))
        }
    }
}

/// Report a failed boot on the socket and end with the boot-failed code.
pub(super) fn boot_failed(
    socket: &UnixStream,
    cause: ReportedBootCause,
    error_name: &str,
    detail: &str,
) -> ChildHostExit {
    match write_boot_failed(socket, cause, error_name, detail) {
        Ok(()) => ChildHostExit::BootFailed,
        Err(_) => ChildHostExit::ParentGone,
    }
}

/// Report the start hook that failed on the socket and end with the code of
/// a failed start hook, whatever became of the report: a worker without the
/// report reads the code.
pub(super) fn start_hook_failed(socket: &UnixStream, failed: &StartHookFailed) -> ChildHostExit {
    let _written = write_boot_failed(
        socket,
        ReportedBootCause::StartHookFailed,
        "StartHookFailed",
        &failed.to_string(),
    );
    ChildHostExit::ChildHookFailed
}

/// Write the `boot_failed` frame on the socket, in place of the ready frame.
///
/// Errors: the `io::Error` of the write; the parent is gone.
fn write_boot_failed(
    socket: &UnixStream,
    cause: ReportedBootCause,
    error_name: &str,
    detail: &str,
) -> io::Result<()> {
    let frame = ChildFrame::BootFailed(BootFailedFrame {
        cause,
        error_name: BootErrorName::cut(error_name),
        detail: BootDetail::cut(detail),
    });
    write_frame(socket, &frame)
}

/// The pool of the own writes of a task child. A handler child writes nothing
/// itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnWritesPool {
    Pool(ChildPool),
    /// A handler child: it runs no task.
    NoOwnWrites,
}

fn pool_of(kind: ChildKind) -> OwnWritesPool {
    match kind {
        ChildKind::Isolated(child) => OwnWritesPool::Pool(child.pool),
        ChildKind::SharedAsync(child) => OwnWritesPool::Pool(child.pool),
        ChildKind::SharedThread(child) => OwnWritesPool::Pool(child.pool),
        ChildKind::Handler => OwnWritesPool::NoOwnWrites,
    }
}

/// The pool of the own writes of a task child.
fn task_pool_of(kind: TaskChild) -> ChildPool {
    match kind {
        TaskChild::Isolated(child) => child.pool,
        TaskChild::SharedAsync(child) => child.pool,
        TaskChild::SharedThread(child) => child.pool,
    }
}

/// How the wake-up pool of a task child grows to its size: by need in a shared async child, whose
/// many seats can ask at one moment, and at once in the other kinds.
///
/// Behind a pooler in transaction mode every kind grows at once: a connection to the pooler is no
/// session of the server, so a call that waits for one saves nothing. Pure.
fn growth_of(kind: TaskChild, sessions: &ServerSessions) -> Growth {
    match (kind, sessions) {
        (TaskChild::Isolated(_) | TaskChild::SharedThread(_), _)
        | (TaskChild::SharedAsync(_), ServerSessions::PgBouncerTransactionMode { .. }) => {
            Growth::AtOnce
        }
        (TaskChild::SharedAsync(child), ServerSessions::Kept) => {
            let seats = u32::try_from(child.seats.get())
                .ok()
                .and_then(NonZeroU32::new)
                .expect("a shared async child has 1 to MAX_SEATS_PER_SHARED_ASYNC_CHILD seats");
            Growth::ByNeed {
                free_size: shared_async_connections_opened_at_once(seats).into(),
                rule: NeedRule {
                    interval: SHARED_ASYNC_POOL_INTERVAL,
                    grows_above: IntervalShare {
                        parts: SHARED_ASYNC_POOL_GROW_SHARE_PARTS,
                    },
                    shrinks_below: IntervalShare {
                        parts: SHARED_ASYNC_POOL_SHRINK_SHARE_PARTS,
                    },
                    intervals_before_shrink: SHARED_ASYNC_POOL_INTERVALS_BEFORE_SHRINK,
                },
            }
        }
    }
}

/// The connections of a task child that only its database steps use. An
/// isolated child has none: its one wake-up runs one transaction after the
/// other on its one connection. Pure.
fn step_connections_of(kind: TaskChild) -> StepConnections {
    let connections = match kind {
        TaskChild::Isolated(_) => return StepConnections::NoneOfTheirOwn,
        TaskChild::SharedAsync(child) => child.database_step_connections,
        TaskChild::SharedThread(child) => child.database_step_connections,
    };
    let connections = u32::try_from(connections.get())
        .expect("database_step_connections is from 0 to MAX_CHILD_POOL_CONNECTIONS");
    match NonZeroU32::new(connections) {
        None => StepConnections::NoneOfTheirOwn,
        Some(own) => StepConnections::Own(own),
    }
}

/// The seats of a task child: one for an isolated child.
fn seats_of(kind: TaskChild) -> usize {
    let seats = match kind {
        TaskChild::Isolated(_) => 1,
        TaskChild::SharedAsync(child) => child.seats.get(),
        TaskChild::SharedThread(child) => child.seats.get(),
    };
    usize::try_from(seats).unwrap_or(usize::MAX).max(1)
}

/// Hands the event loop of the host program the size of its default executor:
/// in a shared async child, the size that the worker computed from the seats.
/// The loop of another child keeps the executor of its host language.
fn size_host_executor(kind: TaskChild, event_loop: &EventLoopWatch) {
    match (kind, event_loop) {
        (TaskChild::SharedAsync(child), EventLoopWatch::Host(host)) => {
            host.set_executor_threads(executor_threads(child));
        }
        (TaskChild::Isolated(_) | TaskChild::SharedThread(_), _)
        | (TaskChild::SharedAsync(_), EventLoopWatch::RuntimeOnly) => {}
    }
}

/// The size of the executor of a shared async child, which the worker computed
/// from the seats. Pure.
fn executor_threads(child: SharedAsyncChild) -> NonZeroUsize {
    usize::try_from(child.executor_threads.get())
        .ok()
        .and_then(NonZeroUsize::new)
        .unwrap_or(NonZeroUsize::MIN)
}

/// The runtime threads of a task child whose bodies run where `event_loop` says.
/// A shared async child of a host program with an event loop of its own polls no
/// body on this runtime. In a Rust child the runtime is the executor of the
/// bodies: a body that blocks its thread must leave one for its neighbours. Pure.
fn runtime_threads(kind: TaskChild, event_loop: &EventLoopWatch) -> NonZeroUsize {
    match (kind, event_loop) {
        (TaskChild::SharedAsync(child), EventLoopWatch::RuntimeOnly) => executor_threads(child),
        (TaskChild::SharedAsync(_), EventLoopWatch::Host(_))
        | (TaskChild::Isolated(_) | TaskChild::SharedThread(_), _) => {
            NonZeroUsize::new(SMALL_RUNTIME_THREADS).unwrap_or(NonZeroUsize::MIN)
        }
    }
}

/// The broker config of a child: the URL of the init frame with the
/// connection settings of the parent's config, a pool of up to `max_size`
/// connections of the child kind with no overflow, `check` as the pre-ping
/// of a session pool, and Python's checkout wait and connection age of a
/// child pool. The `min_size` and the `check` of the main pool are its pool
/// profile ([`kept_open_of`], [`PostgresBroker::connect_child`]). Pure.
///
/// Python's child pool takes the same settings as psycopg connect kwargs
/// (`clients/python/perennial/core/worker/child_pool.py:123-132`, the `kwargs` of
/// `PostgresConfig.pooled_connect_args`). In PgBouncer transaction mode the
/// config also names the parent's session URL, which
/// [`PostgresConfig::validate`] requires in that mode.
pub(super) fn child_broker_config(
    database_url: &str,
    connection: &ChildConnection,
    pool: ChildPool,
) -> PostgresConfig {
    let connections = u32::try_from(pool.max_size.get())
        .ok()
        .and_then(NonZeroU32::new)
        .expect("a child pool max_size is from 1 to MAX_CHILD_POOL_CONNECTIONS");
    let session_database = match &connection.server_sessions {
        ServerSessions::Kept => SessionDatabase::SameAsDatabaseUrl,
        ServerSessions::PgBouncerTransactionMode {
            session_database_url,
        } => SessionDatabase::Separate {
            url: session_database_url.as_str().to_owned(),
        },
    };
    PostgresConfig {
        session_database,
        pool_pre_ping: pool.check,
        pool_timeout: perennial_core_model::manifest::WholeMicroseconds::from_secs(
            CHILD_POOL_CHECKOUT_WAIT_SECONDS,
        ),
        pool_recycle: CHILD_POOL_MAX_AGE,
        pool_idle_close: connection.pool_idle_close,
        tcp_keepalives: connection.tcp_keepalives.into(),
        tcp_user_timeout: connection.tcp_user_timeout.into(),
        echo: connection.statement_log.echo(),
        ..PostgresConfig::from_database_url(database_url).with_exact_pool(connections)
    }
}

/// The connections that a child pool keeps open: its `min_size`. Pure.
fn kept_open_of(pool: ChildPool) -> KeptOpen {
    let min_size = u32::try_from(pool.min_size.get())
        .expect("a child pool min_size is from 0 to MAX_CHILD_POOL_CONNECTIONS");
    match NonZeroU32::new(min_size) {
        None => KeptOpen::NoConnections,
        Some(kept) => KeptOpen::Connections(kept),
    }
}

/// The facts of the client that serves the worker, as the init frame gives
/// them: what the calls that the steps of a wake-up make read of the app. The
/// run ids of a worker's client come from the wall clock. Pure.
fn app_facts_of(init: &InitFrame) -> AttemptAppFacts {
    AttemptAppFacts::of_worker(BuildFacts {
        stored_value_limit: init.stored_value_limit,
        sends_and_starts: init.sends_and_starts,
        ids: IdClock::Wall,
    })
}

/// The database of the child's wake-ups: none on the plain task path (the
/// init frame gives no database), else the pool of the child's kind on the
/// database of the init frame, built inside `runtime` (a pool that keeps
/// connections open starts its open there), and the pool of its database steps
/// ([`step_connections_of`]).
///
/// Errors: the text of the refused settings; no connection is open then.
fn wake_up_database_of(
    runtime: &tokio::runtime::Runtime,
    init: &InitFrame,
    kind: TaskChild,
) -> Result<WakeUpDatabase, String> {
    let Some(database) = &init.database else {
        return Ok(WakeUpDatabase::NoDatabase);
    };
    let pool = task_pool_of(kind);
    let config = child_broker_config(database.database_url.as_str(), &database.connection, pool);
    config.validate().map_err(|error| error.to_string())?;
    let _entered = runtime.enter();
    open_wake_up_database(
        &config,
        kept_open_of(pool),
        growth_of(kind, &database.connection.server_sessions),
        pool.check,
        init.notice_forwarding,
        step_connections_of(kind),
        app_facts_of(init),
    )
    .map_err(|error| error.to_string())
}

/// What the serve loop of a child kind needs beyond the shared context.
enum Serving {
    Isolated,
    SharedAsync {
        watch: PollWatch,
        seats: usize,
    },
    /// `threads` are the seat threads, started at boot.
    SharedThread {
        seats: usize,
        threads: SeatThreads,
    },
}

impl Serving {
    /// How this child runs the bodies of its wake-ups. Pure.
    fn body_hosting(&self) -> BodyHosting {
        match self {
            Self::Isolated => BodyHosting::RuntimeTasks,
            Self::SharedAsync { watch, .. } => {
                BodyHosting::TimedRuntimeTasks(Arc::new(watch.clone()))
            }
            Self::SharedThread { threads, .. } => BodyHosting::SeatThreads(threads.clone()),
        }
    }
}

/// Why a boot step that starts threads failed.
#[derive(Debug)]
enum BootThreadsError {
    /// A thread or a socket of the child's own service failed.
    Service(io::Error),
    /// A seat thread of a shared thread child was refused.
    SeatThread(SeatThreadRefused),
}

impl From<io::Error> for BootThreadsError {
    fn from(error: io::Error) -> Self {
        Self::Service(error)
    }
}

impl From<SeatThreadRefused> for BootThreadsError {
    fn from(refused: SeatThreadRefused) -> Self {
        Self::SeatThread(refused)
    }
}

impl BootThreadsError {
    /// The boot report of this failure: its cause (a resource shortage for
    /// a clearable errno), the name of its error, and its detail. Pure.
    fn boot_report(&self) -> (ReportedBootCause, &'static str, String) {
        match self {
            Self::Service(error) => (
                shortage_or(error, ReportedBootCause::ThreadStartRefused),
                "ThreadStartFailed",
                error.to_string(),
            ),
            Self::SeatThread(refused) => (
                shortage_or(&refused.source, ReportedBootCause::ThreadStartRefused),
                "SeatThreadStartFailed",
                refused.to_string(),
            ),
        }
    }
}

/// Whether the watch thread of a task child of `kind` reads the host loop
/// of `event_loop`: in a shared async child, and for the main thread of a
/// shared thread child. An isolated child has no watch: the parent holds
/// its deadline. Pure.
fn host_loop_watched(kind: TaskChild, event_loop: &EventLoopWatch) -> HostLoopWatched {
    match (kind, event_loop) {
        (_, EventLoopWatch::RuntimeOnly) | (TaskChild::Isolated(_), EventLoopWatch::Host(_)) => {
            HostLoopWatched::NotWatched
        }
        (TaskChild::SharedAsync(_) | TaskChild::SharedThread(_), EventLoopWatch::Host(host)) => {
            HostLoopWatched::Watched(Arc::clone(host))
        }
    }
}

/// Start the writer thread, the watch thread (the poll watch of a shared
/// async child; the host loop watch of a shared thread child whose app
/// gives a host loop), the seat threads of a shared thread child (one per
/// seat), the run lease watch of `held`, and the control thread, which
/// records the leases. The writer and the control thread end the process
/// through `exit`; the lease watch ends it at once
/// (`run_lease::start_lease_watch`) and writes the cause per
/// `lease_end_log`. It publishes how this process hosts
/// its wake-up bodies ([`Serving::body_hosting`]).
///
/// Errors: the first thread that the OS refused, as [`BootThreadsError`];
/// the child reports it and exits. A refused seat thread is its own cause,
/// never a stuck occupant.
fn start_threads(
    socket: &UnixStream,
    reader: FrameReader,
    kind: TaskChild,
    event_loop: &EventLoopWatch,
    exit: &ProcessExit,
    held: &HeldRuns,
    lease_end_log: LeaseEndLog,
) -> Result<
    (
        FrameWriter,
        ChildRelay,
        Serving,
        tokio::sync::mpsc::Receiver<ParentFrame>,
    ),
    BootThreadsError,
> {
    let seats = seats_of(kind);
    let bound =
        MailboxBound::for_seats(NonZeroUsize::new(seats).unwrap_or(NonZeroUsize::MIN)).get();
    let writer = FrameWriter::start(socket.try_clone()?, bound, exit.clone())?;
    let relay = ChildRelay::new(writer.clone());
    let serving = match (kind, host_loop_watched(kind, event_loop)) {
        (TaskChild::Isolated(_), _) => Serving::Isolated,
        (TaskChild::SharedAsync(_), host) => {
            let watch = PollWatch::start(writer.clone(), host)?;
            Serving::SharedAsync { watch, seats }
        }
        (TaskChild::SharedThread(_), host) => {
            if let HostLoopWatched::Watched(_) = &host {
                // The watch of the main thread runs on its own thread; no
                // run registers polls on it.
                let _main_thread_watch = PollWatch::start(writer.clone(), host)?;
            }
            let threads = start_seat_threads(seats)?;
            Serving::SharedThread { seats, threads }
        }
    };
    let clock = RunLeaseClock::new();
    start_lease_watch(clock.clone(), held.clone(), lease_end_log)?;
    let frames = start_control_thread(
        socket.try_clone()?,
        reader,
        bound,
        exit.clone(),
        LeaseIntake::Record(clock),
        ReplyIntake::To(relay.clone()),
    )?;
    Ok((writer, relay, serving, frames))
}

/// Starts one thread per seat of a shared thread child.
fn start_seat_threads(seats: usize) -> Result<SeatThreads, SeatThreadRefused> {
    let seats = NonZeroUsize::new(seats).unwrap_or(NonZeroUsize::MIN);
    SeatThreads::start(seats, SEAT_THREAD_NAME)
}

/// What the worker does after a start hook of a child failed: the end of
/// the log line of the failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AfterHookFailure {
    /// A task child: the worker stops with `CHILD_HOOK_FAILED`.
    WorkerStops,
    /// The handler child: the worker keeps it down until it restarts, and
    /// runs its tasks.
    HandlerChildStaysDown,
}

impl AfterHookFailure {
    fn text(self) -> &'static str {
        match self {
            Self::WorkerStops => "the child exits and the worker stops",
            Self::HandlerChildStaysDown => {
                "the handler child exits and stays down until the worker restarts; the worker \
                 runs on"
            }
        }
    }
}

/// A start hook of a child that failed: its position (from 1) in the `count`
/// hooks of the child, its name and the cause. The child reports its text to
/// the worker ([`start_hook_failed`]). The text names the hook only when the
/// child has more than one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StartHookFailed {
    position: usize,
    count: usize,
    name: String,
    cause: StartHookFailure,
}

impl std::fmt::Display for StartHookFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.count {
            1 => write!(f, "{}", self.cause),
            count => write!(
                f,
                "hook {} of {count} '{}': {}",
                self.position, self.name, self.cause
            ),
        }
    }
}

/// Run the start hooks on `runtime` in their order, each with `facts` and
/// each bounded by `bound` alone (the child passes
/// [`CHILD_START_HOOK_BOUND`]). The first failure ends the run: no later
/// hook runs. A failure is logged with the hook's position, its name, the
/// cause and `after`.
///
/// Errors: [`StartHookFailed`]. The caller reports it to the worker and ends
/// the child ([`start_hook_failed`]).
pub(super) fn run_start_hook(
    runtime: &tokio::runtime::Runtime,
    hook: ChildStartHook,
    facts: ChildStartFacts,
    bound: Duration,
    after: AfterHookFailure,
) -> Result<(), StartHookFailed> {
    let hooks = match hook {
        ChildStartHook::NoHook => return Ok(()),
        ChildStartHook::Run(hooks) => hooks,
    };
    let count = hooks.len();
    for (index, hook) in hooks.into_iter().enumerate() {
        let name = hook.name;
        let position = index + 1;
        if let Err(cause) = run_one_start_hook(runtime, hook.start, facts, bound) {
            tracing::error!(
                pid = std::process::id(),
                "start hook {position} of {count} '{name}' of the child failed: {cause}; {}",
                after.text(),
            );
            return Err(StartHookFailed {
                position,
                count,
                name,
                cause,
            });
        }
    }
    Ok(())
}

/// Why one start hook failed. The text is the cause that the child logs and
/// reports after the hook's name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum StartHookFailure {
    #[error("it returned an error: {0}")]
    Returned(ChildHookFailure),
    /// The panic text.
    #[error("it panicked: {0}")]
    Panicked(String),
    /// The bound that the hook ran past; the hook is left running.
    #[error("it ran longer than {} ms", .0.as_millis())]
    RanPastBound(Duration),
    /// The runtime dropped the hook's task before it gave an outcome.
    #[error("it ended with no outcome")]
    NoOutcome,
}

/// Run one start hook on `runtime` with `facts`, bounded by `bound`. The
/// bound is kept by this thread, not by a runtime timer, so a hook that
/// holds every runtime thread still passes it. A hook that runs past the
/// bound is left running: the child exits.
///
/// Errors: [`StartHookFailure`].
fn run_one_start_hook(
    runtime: &tokio::runtime::Runtime,
    start: Box<dyn FnOnce(ChildStartFacts) -> ChildStartFuture + Send + Sync>,
    facts: ChildStartFacts,
    bound: Duration,
) -> Result<(), StartHookFailure> {
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let _hook_task = runtime.spawn(async move {
        let outcome = CatchPanic::new(async move { start(facts).await }).await;
        // The receiver is gone only after the bound passed.
        let _sent = sender.send(outcome);
    });
    match receiver.recv_timeout(bound) {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(failure))) => Err(StartHookFailure::Returned(failure)),
        Ok(Err(record)) => Err(StartHookFailure::Panicked(record.text)),
        Err(RecvTimeoutError::Timeout) => Err(StartHookFailure::RanPastBound(bound)),
        Err(RecvTimeoutError::Disconnected) => Err(StartHookFailure::NoOutcome),
    }
}

/// Why the init frame and the app of a task child disagree about the start
/// hook: a closed boot refusal, never a panic.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum StartHookMismatch {
    #[error(
        "the init frame names a start hook of at most {0} microseconds, and the app of this child \
         has none"
    )]
    FrameWithoutHook(u64),
    #[error("the app of this child has a start hook, and its init frame names none")]
    HookWithoutFrame,
}

/// The outcome of [`run_task_start_hook`]: the hook ran, the hook failed, or
/// the init frame and the app disagree about the hook.
#[derive(Debug)]
enum TaskStartHookError {
    Mismatch(StartHookMismatch),
    Failed(StartHookFailed),
}

/// Run the start hook of a task child of `kind` for at most the time
/// limit of its init frame `limit` ([`run_start_hook`]).
///
/// Errors: [`StartHookMismatch`] when the init frame and the app disagree
/// about the start hook (a closed boot refusal), or [`StartHookFailed`] when
/// the hook fails.
fn run_task_start_hook(
    runtime: &tokio::runtime::Runtime,
    hook: ChildStartHook,
    limit: StartHookLimit,
    kind: TaskChild,
) -> Result<(), TaskStartHookError> {
    let has_hook = match &hook {
        ChildStartHook::NoHook => false,
        ChildStartHook::Run(hooks) => !hooks.is_empty(),
    };
    let bound = match (limit, has_hook) {
        (StartHookLimit::Within(max), true) => Duration::from_micros(max.get()),
        (StartHookLimit::NoStartHook, false) => return Ok(()),
        (StartHookLimit::Within(max), false) => {
            return Err(TaskStartHookError::Mismatch(
                StartHookMismatch::FrameWithoutHook(max.get()),
            ))
        }
        (StartHookLimit::NoStartHook, true) => {
            return Err(TaskStartHookError::Mismatch(
                StartHookMismatch::HookWithoutFrame,
            ))
        }
    };
    run_start_hook(
        runtime,
        hook,
        task_start_facts(kind),
        bound,
        AfterHookFailure::WorkerStops,
    )
    .map_err(TaskStartHookError::Failed)
}

fn boot_and_serve(
    mut app: ChildApp,
    socket: &UnixStream,
    reader: FrameReader,
    init: &InitFrame,
) -> ChildHostExit {
    match std::mem::replace(&mut app.host.log_setup, ChildLogSetup::NoSetup) {
        ChildLogSetup::NoSetup => {}
        ChildLogSetup::Install(install) => install(init.log_level),
    }
    if let Err(another) = served_app_refusal(&init.served_app, &app.host.served_app) {
        tracing::error!(error = %another, "{another}");
        return boot_failed(
            socket,
            ReportedBootCause::AnotherAppServed,
            "AnotherAppServed",
            &another.to_string(),
        );
    }
    match hosted_child(init.child_kind) {
        HostedChild::Task(kind) => boot_and_serve_tasks(app, socket, reader, init, kind),
        HostedChild::Handler => boot_and_serve_handlers(
            app.host.handler_child,
            &init.ended_spans,
            socket,
            reader,
            app.host.exit,
        ),
    }
}

/// The body scope of a task child: the scope of the host, or the one that
/// `worker_setting` (the init frame) describes. The exporter starts on
/// `runtime`.
///
/// Errors: [`OtlpTraceError`] when the exporter of the worker's endpoint
/// cannot be built. The child then runs its bodies with no span
/// ([`log_no_spans`]).
fn body_scope_of(
    runtime: &tokio::runtime::Runtime,
    source: &BodyScopeSource,
    worker_setting: &WorkerEndedSpans,
) -> Result<BodyScope, OtlpTraceError> {
    match source {
        BodyScopeSource::Scope(scope) => Ok(scope.clone()),
        BodyScopeSource::WorkerSetting => {
            let _entered = runtime.enter();
            BodyScope::from_manifest(worker_setting)
        }
    }
}

/// Logs that this child exports no attempt span, with the cause. A task needs
/// no span, so the child boots and serves without them: a host with no CA
/// certificates builds no exporter in any child.
pub(super) fn log_no_spans(error: &OtlpTraceError) {
    tracing::warn!(
        %error,
        "this child exports no attempt span; it serves its tasks and handlers: {error}",
    );
}

/// Boot a task child of `kind` and serve its runs until the stop frame or
/// the end of the parent. Its start hooks get the facts of `kind`.
fn boot_and_serve_tasks(
    mut app: ChildApp,
    socket: &UnixStream,
    reader: FrameReader,
    init: &InitFrame,
    kind: TaskChild,
) -> ChildHostExit {
    mark_process_runs_task_bodies();
    let runtime = match start_child_runtime(runtime_threads(kind, &app.host.event_loop)) {
        Ok(runtime) => runtime,
        Err((cause, detail)) => {
            return boot_failed(socket, cause, "RuntimeStartFailed", &detail);
        }
    };
    let body_scope = match body_scope_of(runtime, &app.host.body_scope, &init.ended_spans) {
        Ok(scope) => scope,
        Err(error) => {
            log_no_spans(&error);
            BodyScope::NoScope
        }
    };
    if let WorkerEndedSpans::MakeSpans { endpoint } = &init.ended_spans {
        perennial_core_telemetry::telemetry::hierarchy::install_otlp_sink(
            endpoint.as_str().to_owned(),
        );
    }
    let wake_ups = match wake_up_database_of(runtime, init, kind) {
        Ok(database) => database,
        Err(detail) => {
            return boot_failed(
                socket,
                ReportedBootCause::ChildPoolSetupFailed,
                "DatabaseError",
                &detail,
            );
        }
    };
    size_host_executor(kind, &app.host.event_loop);
    let start_hook = app.code.take_child_start();
    match run_task_start_hook(runtime, start_hook, init.start_hook, kind) {
        Ok(()) => {}
        Err(TaskStartHookError::Mismatch(mismatch)) => {
            return boot_failed(
                socket,
                ReportedBootCause::AppLoadFailed,
                "StartHookMismatch",
                &mismatch.to_string(),
            );
        }
        Err(TaskStartHookError::Failed(failed)) => return start_hook_failed(socket, &failed),
    }
    let held_runs = HeldRuns::default();
    let (writer, relay, serving, mut frames) = match start_threads(
        socket,
        reader,
        kind,
        &app.host.event_loop,
        &app.host.exit,
        &held_runs,
        app.host.lease_end_log,
    ) {
        Ok(threads) => threads,
        Err(error) => {
            let (cause, error_name, detail) = error.boot_report();
            return boot_failed(socket, cause, error_name, &detail);
        }
    };
    let pid = std::process::id();
    let own_pid =
        ProcessId::new(pid).expect("the OS gives a process a pid from 1 to the largest pid_t");
    writer.send_blocking(ChildFrame::Ready(ReadyFrame {
        pid: own_pid,
        rss: read_rss(),
    }));
    let ChildApp { code, host } = app;
    let context = HostContext {
        code: Arc::new(code),
        host: Arc::new(host),
        body_scope,
        writer,
        relay,
        held_runs,
        wake_ups,
        body_hosting: serving.body_hosting(),
        claimed_by: ClaimHolder::Worker,
    };
    let scope_at_stop = context.body_scope.clone();
    let end = runtime.block_on(async move {
        match serving {
            Serving::Isolated => serve_isolated(context, &mut frames).await,
            Serving::SharedAsync { watch, seats } => {
                serve_shared_async(context, watch, &mut frames, seats).await
            }
            Serving::SharedThread { seats, threads } => {
                serve_shared_thread(context, &mut frames, seats, threads).await
            }
        }
    });
    scope_at_stop.finish();
    perennial_core_telemetry::telemetry::hierarchy::flush();
    // The process runtime is never shut down: the binary exits with the
    // code, so work that still runs (a stuck body) does not hold the exit.
    exit_of_serve(end)
}

/// The exit of a task child whose serve loop ended with `end`. Pure.
pub(super) fn exit_of_serve(end: TaskServeEnd) -> ChildHostExit {
    match end {
        TaskServeEnd::Stopped => ChildHostExit::Stopped,
        TaskServeEnd::BadParentFrame(body) => ChildHostExit::BadParentFrame(body),
        TaskServeEnd::ParentGone => ChildHostExit::ParentGone,
        TaskServeEnd::CoreStopped(body) => ChildHostExit::CoreStopped(body),
        TaskServeEnd::EnginePanicked(body) => ChildHostExit::EnginePanicked(body),
    }
}

#[cfg(all(test, target_os = "linux"))]
mod death_signal_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::executor::protocol::{
        DatabaseUrl, ExecutorThreads, PoolMaxSize, PoolMinSize, StartHookMicros,
    };
    use perennial_core_durable::durable::StepPool;
    use perennial_core_model::core::child_start::{AsyncSeats, ThreadSeats};
    use perennial_core_model::core::config::socket::{
        KeepaliveProbes, KeepaliveSeconds, TcpKeepalivesConfig, TcpUserTimeoutConfig,
        TcpUserTimeoutMicros,
    };
    use perennial_core_model::core::config::socket::{Keepalives, SocketSettings, TcpUserTimeout};
    use perennial_core_store::broker::core_rows::StatementLog;

    const URL: &str = "postgresql://user:secret@localhost:5432/db";
    const SESSION_URL: &str = "postgresql://user:secret@direct:5432/db";

    fn child_pool(max_size: u64, check: bool) -> ChildPool {
        ChildPool {
            min_size: PoolMinSize::new(0).expect("0 is a pool min size"),
            max_size: PoolMaxSize::new(max_size).expect("the test max size is inside its bounds"),
            check,
        }
    }

    fn small_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a test runtime starts")
    }

    fn hook<C, F>(make: C) -> ChildStartHook
    where
        C: FnOnce() -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), ChildHookFailure>> + Send + 'static,
    {
        ChildStartHook::Run(vec![named("hook", make)])
    }

    fn named<C, F>(name: &str, make: C) -> NamedChildStartHook
    where
        C: FnOnce() -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), ChildHookFailure>> + Send + 'static,
    {
        NamedChildStartHook {
            name: name.to_owned(),
            start: Box::new(move |_facts| -> ChildStartFuture { Box::pin(make()) }),
        }
    }

    /// The facts of an isolated child, for the tests of the hook order and
    /// bound.
    const FACTS: ChildStartFacts = ChildStartFacts::Isolated;

    /// A hook that records `name` in `calls`, sleeps `sleep` on the runtime
    /// and then returns `Ok`.
    fn recording(
        calls: &Arc<std::sync::Mutex<Vec<&'static str>>>,
        name: &'static str,
        sleep: Duration,
    ) -> NamedChildStartHook {
        let calls = Arc::clone(calls);
        named(name, move || async move {
            calls.lock().expect("the test lock").push(name);
            tokio::time::sleep(sleep).await;
            Ok(())
        })
    }

    const SHORT_BOUND: Duration = Duration::from_millis(200);

    /// Python `test_child_process_hooks.py`: a hook that returns, and no
    /// hook, let the child report ready.
    #[test]
    fn a_hook_that_returns_lets_the_child_start() {
        let runtime = small_runtime();
        assert_eq!(
            run_start_hook(
                &runtime,
                ChildStartHook::NoHook,
                FACTS,
                SHORT_BOUND,
                AfterHookFailure::WorkerStops
            ),
            Ok(())
        );
        assert_eq!(
            run_start_hook(
                &runtime,
                hook(|| async { Ok(()) }),
                FACTS,
                SHORT_BOUND,
                AfterHookFailure::WorkerStops
            ),
            Ok(())
        );
        runtime.shutdown_background();
    }

    /// #1402: a hook that returns an error, one that panics, and one that
    /// runs past its bound each end the child with 173, and the report that
    /// the worker reads names the cause.
    #[test]
    fn a_hook_that_fails_panics_or_hangs_ends_the_child_with_173() {
        let runtime = small_runtime();
        let failing = hook(|| async {
            Err(ChildHookFailure {
                cause: "the cache did not open".to_owned(),
            })
        });
        let panicking = hook(|| async {
            if std::hint::black_box(true) {
                panic!("the hook panicked");
            }
            Ok(())
        });
        let hanging = hook(|| async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        });
        for (start, cause) in [
            (failing, "it returned an error: the cache did not open"),
            (panicking, "it panicked: "),
            (hanging, "it ran longer than 200 ms"),
        ] {
            let failed = run_start_hook(
                &runtime,
                start,
                FACTS,
                SHORT_BOUND,
                AfterHookFailure::WorkerStops,
            )
            .expect_err("the hook fails");
            let text = failed.to_string();
            assert!(text.starts_with(cause), "{text}");
            let (ours, theirs) = UnixStream::pair().expect("a socket pair");
            let exit = start_hook_failed(&ours, &failed);
            assert_eq!(exit, ChildHostExit::ChildHookFailed);
            assert_eq!(exit.exit_code(), 173);
            drop(ours);
            assert_eq!(
                the_one_frame_of(&theirs),
                ChildFrame::BootFailed(BootFailedFrame {
                    cause: ReportedBootCause::StartHookFailed,
                    error_name: BootErrorName::cut("StartHookFailed"),
                    detail: BootDetail::cut(&text),
                })
            );
        }
        runtime.shutdown_background();
    }

    /// A worker that the report of a failed start hook does not reach reads
    /// the exit code: the code stays the one of the hook.
    #[test]
    fn a_failed_start_hook_keeps_its_exit_code_when_the_report_reaches_nobody() {
        let (gone, peer) = UnixStream::pair().expect("a socket pair");
        drop(peer);
        let failed = StartHookFailed {
            position: 1,
            count: 1,
            name: "open_cache".to_owned(),
            cause: StartHookFailure::NoOutcome,
        };
        assert_eq!(
            start_hook_failed(&gone, &failed),
            ChildHostExit::ChildHookFailed
        );
    }

    /// An isolated task child for the tests of the start hook limit.
    fn isolated_task_child() -> TaskChild {
        TaskChild::Isolated(IsolatedChild {
            pool: child_pool(1, false),
        })
    }

    /// A task child runs its start hook for the time limit of its init
    /// frame: a hook within the limit lets the child start, a hook past it
    /// ends the child with 173, and a child with no hook and a frame that
    /// names none starts.
    #[test]
    fn a_task_child_runs_its_start_hook_for_the_limit_of_its_init_frame() {
        let runtime = small_runtime();
        let limit = StartHookLimit::Within(StartHookMicros::new(1_000_000).expect("1 s"));
        let quick = hook(|| async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(())
        });
        assert!(matches!(
            run_task_start_hook(&runtime, quick, limit, isolated_task_child()),
            Ok(())
        ));
        let short = StartHookLimit::Within(StartHookMicros::new(100_000).expect("100 ms"));
        let slow = hook(|| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        });
        assert!(matches!(
            run_task_start_hook(&runtime, slow, short, isolated_task_child()),
            Err(TaskStartHookError::Failed(StartHookFailed {
                cause: StartHookFailure::RanPastBound(_),
                ..
            }))
        ));
        assert!(matches!(
            run_task_start_hook(
                &runtime,
                ChildStartHook::NoHook,
                StartHookLimit::NoStartHook,
                isolated_task_child()
            ),
            Ok(())
        ));
        runtime.shutdown_background();
    }

    /// An init frame that names no start hook for an app that has one is a
    /// closed boot refusal, not a panic.
    #[test]
    fn a_hook_with_no_limit_in_the_init_frame_is_a_closed_refusal() {
        let runtime = small_runtime();
        let ended = run_task_start_hook(
            &runtime,
            hook(|| async { Ok(()) }),
            StartHookLimit::NoStartHook,
            isolated_task_child(),
        );
        runtime.shutdown_background();
        assert!(matches!(
            ended,
            Err(TaskStartHookError::Mismatch(
                StartHookMismatch::HookWithoutFrame
            ))
        ));
    }

    /// An init frame that names a start hook for an app without one is a
    /// closed boot refusal, not a panic.
    #[test]
    fn a_limit_without_a_hook_in_the_app_is_a_closed_refusal() {
        let runtime = small_runtime();
        let max = crate::worker::executor::protocol::StartHookMicros::new(1_000)
            .expect("a positive bound");
        let ended = run_task_start_hook(
            &runtime,
            ChildStartHook::NoHook,
            StartHookLimit::Within(max),
            isolated_task_child(),
        );
        runtime.shutdown_background();
        assert!(matches!(
            ended,
            Err(TaskStartHookError::Mismatch(
                StartHookMismatch::FrameWithoutHook(1_000)
            ))
        ));
    }

    /// #656, Python `on_shared_async_child_start`: each hook has the bound
    /// alone. Two hooks that each run for most of the bound pass, though
    /// together they run longer than it; they run in registration order.
    #[test]
    fn each_hook_has_the_bound_alone_and_the_hooks_run_in_order() {
        let runtime = small_runtime();
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let bound = Duration::from_millis(1_000);
        let most_of_the_bound = Duration::from_millis(600);
        let hooks = ChildStartHook::Run(vec![
            recording(&calls, "first", most_of_the_bound),
            recording(&calls, "second", most_of_the_bound),
        ]);
        let started = std::time::Instant::now();
        assert_eq!(
            run_start_hook(&runtime, hooks, FACTS, bound, AfterHookFailure::WorkerStops),
            Ok(())
        );
        assert!(started.elapsed() > bound);
        assert_eq!(
            *calls.lock().expect("the test lock"),
            vec!["first", "second"]
        );
        runtime.shutdown_background();
    }

    /// Python `test_failing_hook_exits_173_and_skips_rest`: the first hook
    /// that fails ends the start; no later hook runs.
    #[test]
    fn the_first_failing_hook_ends_the_start_and_skips_the_rest() {
        let runtime = small_runtime();
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let failing = named("second", || async {
            Err(ChildHookFailure {
                cause: "the cache did not open".to_owned(),
            })
        });
        let hooks = ChildStartHook::Run(vec![
            recording(&calls, "first", Duration::ZERO),
            failing,
            recording(&calls, "third", Duration::ZERO),
        ]);
        let failed = run_start_hook(
            &runtime,
            hooks,
            FACTS,
            SHORT_BOUND,
            AfterHookFailure::WorkerStops,
        )
        .expect_err("the second hook fails");
        assert_eq!(
            failed.to_string(),
            "hook 2 of 3 'second': it returned an error: the cache did not open"
        );
        assert_eq!(*calls.lock().expect("the test lock"), vec!["first"]);
        runtime.shutdown_background();
    }

    /// An empty list runs nothing, as `NoHook`.
    #[test]
    fn an_empty_hook_list_lets_the_child_start() {
        let runtime = small_runtime();
        assert_eq!(
            run_start_hook(
                &runtime,
                ChildStartHook::Run(Vec::new()),
                FACTS,
                SHORT_BOUND,
                AfterHookFailure::WorkerStops
            ),
            Ok(())
        );
        runtime.shutdown_background();
    }

    /// The cause of each failure kind, which the log line gives after the
    /// hook's name.
    #[test]
    fn the_cause_names_the_failure() {
        let runtime = small_runtime();
        let failing = named("failing", || async {
            Err(ChildHookFailure {
                cause: "the cache did not open".to_owned(),
            })
        });
        let returned = run_one_start_hook(&runtime, failing.start, FACTS, SHORT_BOUND).unwrap_err();
        assert_eq!(
            returned.to_string(),
            "it returned an error: the cache did not open"
        );
        let panicking = named("panicking", || async {
            if std::hint::black_box(true) {
                panic!("the hook panicked");
            }
            Ok(())
        });
        let panicked =
            run_one_start_hook(&runtime, panicking.start, FACTS, SHORT_BOUND).unwrap_err();
        assert!(
            matches!(&panicked, StartHookFailure::Panicked(text) if text.contains("the hook panicked")),
            "{panicked:?}"
        );
        let hanging = named("hanging", || async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        });
        let ran_past = run_one_start_hook(&runtime, hanging.start, FACTS, SHORT_BOUND).unwrap_err();
        assert_eq!(ran_past, StartHookFailure::RanPastBound(SHORT_BOUND));
        assert_eq!(ran_past.to_string(), "it ran longer than 200 ms");
        runtime.shutdown_background();
    }

    /// The bound holds when the hook holds the only runtime thread: the
    /// child's own thread keeps it, not a runtime timer.
    #[test]
    fn a_hook_that_holds_the_runtime_thread_still_passes_its_bound() {
        let runtime = small_runtime();
        let started = std::time::Instant::now();
        let holding = hook(|| async {
            std::thread::sleep(Duration::from_secs(5));
            Ok(())
        });
        let failed = run_start_hook(
            &runtime,
            holding,
            FACTS,
            SHORT_BOUND,
            AfterHookFailure::WorkerStops,
        )
        .expect_err("the hook runs past its bound");
        assert_eq!(failed.cause, StartHookFailure::RanPastBound(SHORT_BOUND));
        assert!(started.elapsed() < Duration::from_secs(4));
        runtime.shutdown_background();
    }

    /// The failure line of a start hook names what the worker does after
    /// it: a failed task child stops the worker; a failed handler child
    /// stays down while the worker runs on.
    #[test]
    fn the_failure_line_names_what_the_worker_does_after_it() {
        assert!(AfterHookFailure::WorkerStops
            .text()
            .contains("the worker stops"));
        assert!(AfterHookFailure::HandlerChildStaysDown
            .text()
            .contains("the worker runs on"));
    }

    /// The start facts of each task child: its kind, and the seats of a
    /// shared child.
    #[test]
    fn the_start_facts_name_the_kind_and_the_seats_of_a_task_child() {
        let isolated = TaskChild::Isolated(IsolatedChild {
            pool: child_pool(2, false),
        });
        let fifty = AsyncSeats::new(50).expect("50 async seats");
        let shared_async = TaskChild::SharedAsync(SharedAsyncChild {
            seats: fifty,
            pool: child_pool(3, true),
            executor_threads: ExecutorThreads::new(4).expect("4 executor threads"),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        });
        let four = ThreadSeats::new(4).expect("4 thread seats");
        let limit_bytes = std::num::NonZeroU64::new(1_610_612_736).expect("1.5 GiB is above 0");
        let shared_thread = |recycle_above: MemoryLimit| {
            TaskChild::SharedThread(SharedThreadChild {
                seats: four,
                pool: child_pool(3, true),
                max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(
                    15_000_000,
                )
                .expect("15 s is a drain time"),
                database_step_connections:
                    crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                        .expect("0 is a database step pool size"),
                recycle_above,
            })
        };
        assert_eq!(task_start_facts(isolated), ChildStartFacts::Isolated);
        assert_eq!(
            task_start_facts(shared_async),
            ChildStartFacts::SharedAsync { seats: fifty }
        );
        assert_eq!(fifty.get(), 50);
        assert_eq!(
            task_start_facts(shared_thread(MemoryLimit::AtBytes(limit_bytes))),
            ChildStartFacts::SharedThread {
                seats: four,
                recycle_above: MemoryLimit::AtBytes(limit_bytes),
            }
        );
        assert_eq!(
            task_start_facts(shared_thread(MemoryLimit::Off)),
            ChildStartFacts::SharedThread {
                seats: four,
                recycle_above: MemoryLimit::Off,
            }
        );
        assert_eq!(four.get(), 4);
    }

    /// The longest that a seat job waits for the other seats, and that the
    /// test waits for the report of a seat. A child with fewer seat threads
    /// than seats fails the test within it, and does not hang it.
    const SEAT_MEETING_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

    /// A thread child starts one thread per seat: as many jobs as seats run
    /// at once. Each job counts itself running and waits, within
    /// [`SEAT_MEETING_BOUND`], until every seat runs a job.
    #[test]
    fn a_thread_child_starts_the_seat_threads_of_its_seats_at_boot() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let seats = 3;
        let threads = start_seat_threads(seats).expect("the seat threads start");
        let running = Arc::new(AtomicUsize::new(0));
        let (report, reports) = std::sync::mpsc::channel();
        for _ in 0..seats {
            let running = Arc::clone(&running);
            let report = report.clone();
            threads
                .run(Box::new(move || {
                    running.fetch_add(1, Ordering::SeqCst);
                    let until = std::time::Instant::now() + SEAT_MEETING_BOUND;
                    while running.load(Ordering::SeqCst) < seats
                        && std::time::Instant::now() < until
                    {
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    let _sent = report.send(running.load(Ordering::SeqCst) >= seats);
                }))
                .expect("a seat takes the job");
        }
        for _ in 0..seats {
            let met = reports
                .recv_timeout(SEAT_MEETING_BOUND * 2)
                .expect("every seat job reports within the bound");
            assert!(met, "every seat runs its job at the same time");
        }
    }

    /// An OS refusal of a seat thread is a named boot failure: a clearable
    /// errno is a resource shortage, and the error name is its own, not the
    /// name of a failure of the child's service threads.
    #[test]
    fn a_refused_seat_thread_is_a_boot_failure_with_its_own_name_and_cause() {
        let refused = SeatThreadRefused {
            index: 2,
            seats: 4,
            source: io::Error::from_raw_os_error(libc::EAGAIN),
        };
        let (cause, name, detail) = BootThreadsError::SeatThread(refused).boot_report();
        assert_eq!(
            cause,
            ReportedBootCause::ResourceShortage(ShortageErrno::Eagain)
        );
        assert_eq!(name, "SeatThreadStartFailed");
        assert!(detail.contains("seat thread 2 of 4"), "{detail}");
        let service = BootThreadsError::Service(io::Error::other("no socket"));
        let (cause, name, detail) = service.boot_report();
        assert_eq!(cause, ReportedBootCause::ThreadStartRefused);
        assert_eq!(name, "ThreadStartFailed");
        assert_eq!(detail, "no socket");
    }

    /// Each start hook gets the facts that the child passes: every hook of
    /// the list, in its order.
    #[test]
    fn each_start_hook_gets_the_facts_of_its_child() {
        let runtime = small_runtime();
        let four = ThreadSeats::new(4).expect("4 thread seats");
        let fifty = AsyncSeats::new(50).expect("50 async seats");
        for facts in [
            ChildStartFacts::Isolated,
            ChildStartFacts::SharedAsync { seats: fifty },
            ChildStartFacts::SharedThread {
                seats: four,
                recycle_above: MemoryLimit::Off,
            },
        ] {
            let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
            let recording = |name: &'static str| {
                let seen = Arc::clone(&seen);
                NamedChildStartHook {
                    name: name.to_owned(),
                    start: Box::new(move |facts| -> ChildStartFuture {
                        Box::pin(async move {
                            seen.lock().expect("the test lock").push((name, facts));
                            Ok(())
                        })
                    }),
                }
            };
            let hooks = ChildStartHook::Run(vec![recording("first"), recording("second")]);
            assert_eq!(
                run_start_hook(
                    &runtime,
                    hooks,
                    facts,
                    SHORT_BOUND,
                    AfterHookFailure::WorkerStops
                ),
                Ok(())
            );
            assert_eq!(
                *seen.lock().expect("the test lock"),
                vec![("first", facts), ("second", facts)]
            );
        }
        runtime.shutdown_background();
    }

    /// The handler kind boots a handler child; each task kind boots a task
    /// child with its own settings and runtime threads.
    #[test]
    fn the_init_kind_names_the_child_that_the_host_boots() {
        assert_eq!(hosted_child(ChildKind::Handler), HostedChild::Handler);
        let isolated = IsolatedChild {
            pool: child_pool(2, false),
        };
        assert_eq!(
            hosted_child(ChildKind::Isolated(isolated)),
            HostedChild::Task(TaskChild::Isolated(isolated))
        );
        let shared = SharedAsyncChild {
            seats: AsyncSeats::new(8).expect("8 async seats"),
            pool: child_pool(3, true),
            executor_threads: ExecutorThreads::new(4).expect("4 executor threads"),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        };
        let HostedChild::Task(kind) = hosted_child(ChildKind::SharedAsync(shared)) else {
            panic!("a shared async child runs task bodies");
        };
        assert_eq!(seats_of(kind), 8);
        // A Rust child polls its bodies on the runtime; a host loop polls them itself.
        let on_the_runtime = EventLoopWatch::RuntimeOnly;
        let on_a_host_loop = EventLoopWatch::Host(Arc::new(super::super::HostLoop::new()));
        assert_eq!(runtime_threads(kind, &on_the_runtime).get(), 4);
        assert_eq!(runtime_threads(kind, &on_a_host_loop).get(), 2);
        assert_eq!(task_pool_of(kind), child_pool(3, true));
        let isolated_kind = TaskChild::Isolated(isolated);
        assert_eq!(runtime_threads(isolated_kind, &on_the_runtime).get(), 2);
        assert_eq!(seats_of(TaskChild::Isolated(isolated)), 1);
    }

    /// The watch thread reads the host loop of the app in a shared async
    /// child and for the main thread of a shared thread child; an isolated
    /// child, and an app with no host loop, watch none.
    #[test]
    fn the_host_loop_is_watched_in_shared_children_only() {
        let isolated = TaskChild::Isolated(IsolatedChild {
            pool: child_pool(2, false),
        });
        let shared_async = TaskChild::SharedAsync(SharedAsyncChild {
            seats: AsyncSeats::new(50).expect("50 async seats"),
            pool: child_pool(3, true),
            executor_threads: ExecutorThreads::new(4).expect("4 executor threads"),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        });
        let shared_thread = TaskChild::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(4).expect("4 thread seats"),
            pool: child_pool(3, true),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
            recycle_above: MemoryLimit::Off,
        });
        let host = Arc::new(super::super::HostLoop::new());
        let with_host = EventLoopWatch::Host(Arc::clone(&host));
        let watched = |kind: TaskChild, event_loop: &EventLoopWatch| -> Option<bool> {
            match host_loop_watched(kind, event_loop) {
                HostLoopWatched::NotWatched => None,
                HostLoopWatched::Watched(watched) => Some(Arc::ptr_eq(&watched, &host)),
            }
        };
        assert_eq!(watched(isolated, &with_host), None);
        assert_eq!(watched(shared_async, &with_host), Some(true));
        assert_eq!(watched(shared_thread, &with_host), Some(true));
        for kind in [isolated, shared_async, shared_thread] {
            assert_eq!(
                watched(kind, &EventLoopWatch::RuntimeOnly),
                None,
                "{kind:?}"
            );
        }
    }

    /// The init frame of a child of `child_kind` that runs wake-ups on [`URL`].
    fn wake_up_init(child_kind: ChildKind) -> InitFrame {
        InitFrame {
            program: ChildProgram::Host,
            log_level: ChildLogLevel::Info,
            database: Some(crate::worker::executor::protocol::ChildDatabaseInit {
                database_url: DatabaseUrl::new(URL.to_owned()),
                connection: ChildConnection::default(),
            }),
            process_name: "perennial-child".to_owned(),
            start_hook: StartHookLimit::NoStartHook,
            stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
                1_048_576,
            )
            .expect("1 MiB is a stored value limit"),
            child_kind,
            sends_and_starts:
                perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
            notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
            ended_spans: WorkerEndedSpans::NoSpans,
            served_app: ServedApp::NoClient,
        }
    }

    /// The statement log setting of the worker reaches the pool config of the
    /// wake-ups of a child, and the statements that the child runs itself.
    #[test]
    fn the_wake_ups_of_a_child_have_the_statement_log_of_the_worker() {
        for statement_log in [StatementLog::Info, StatementLog::Off] {
            let connection = ChildConnection {
                statement_log,
                ..ChildConnection::default()
            };
            let config = child_broker_config(URL, &connection, child_pool(2, false));
            assert_eq!(StatementLog::from_echo(config.echo), statement_log);

            let child = IsolatedChild {
                pool: child_pool(2, false),
            };
            let mut init = wake_up_init(ChildKind::Isolated(child));
            init.database
                .as_mut()
                .expect("the child runs wake-ups")
                .connection = connection;
            let runtime = small_runtime();
            let opened = wake_up_database_of(&runtime, &init, TaskChild::Isolated(child));
            runtime.shutdown_background();
            let Ok(WakeUpDatabase::Open(core)) = opened else {
                panic!("a child with a database opens its pools");
            };
            assert_eq!(core.statement_log(), statement_log);
        }
    }

    /// The most connections that a child of `kind` opens for its wake-ups and
    /// for its database steps. It connects to nothing.
    fn pool_sizes_of(kind: TaskChild) -> (usize, usize) {
        let child_kind = match kind {
            TaskChild::Isolated(child) => ChildKind::Isolated(child),
            TaskChild::SharedAsync(child) => ChildKind::SharedAsync(child),
            TaskChild::SharedThread(child) => ChildKind::SharedThread(child),
        };
        let runtime = small_runtime();
        let opened = wake_up_database_of(&runtime, &wake_up_init(child_kind), kind);
        runtime.shutdown_background();
        let Ok(WakeUpDatabase::Open(core)) = opened else {
            panic!("a child with a database opens its pools");
        };
        let steps = match core.step_pool() {
            StepPool::SameAsWakeUp => 0,
            StepPool::Separate { pool } => pool.status().max_size,
        };
        (core.pool().status().max_size, steps)
    }

    /// A shared child opens a pool for its `database_step_connections` beside
    /// the pool of its wake-ups: together they hold the connections that the
    /// connection fit of the worker counts for the child. A child with none, and
    /// an isolated child, opens one pool.
    #[test]
    fn a_shared_child_opens_a_pool_of_its_database_step_connections() {
        let steps = |connections: u64| {
            crate::worker::executor::protocol::DatabaseStepConnections::new(connections)
                .expect("a database step pool size")
        };
        let drain = crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
            .expect("15 s is a drain time");
        let shared_async = |connections: u64| {
            TaskChild::SharedAsync(SharedAsyncChild {
                seats: AsyncSeats::new(50).expect("50 async seats"),
                pool: child_pool(5, false),
                executor_threads: ExecutorThreads::new(4).expect("4 executor threads"),
                max_drain_time: drain,
                database_step_connections: steps(connections),
            })
        };
        let shared_thread = TaskChild::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(4).expect("4 thread seats"),
            pool: child_pool(2, false),
            max_drain_time: drain,
            database_step_connections: steps(1),
            recycle_above: MemoryLimit::Off,
        });
        let isolated = TaskChild::Isolated(IsolatedChild {
            pool: child_pool(1, false),
        });

        let (of_wake_ups, of_steps) = pool_sizes_of(shared_async(3));
        assert_eq!((of_wake_ups, of_steps), (5, 3));
        assert_eq!(pool_sizes_of(shared_async(0)), (5, 0));
        assert_eq!(pool_sizes_of(shared_thread), (2, 1));
        assert_eq!(pool_sizes_of(isolated), (1, 0));
        let counted = crate::worker::connection_fit::ModePools {
            mode: perennial_core_model::core::task::execution::ExecutionMode::SharedAsync,
            children: 1,
            draining_children: 0,
            per_child: 5,
            database_step_connections: 3,
        };
        assert_eq!(
            u64::try_from(of_wake_ups + of_steps).expect("a small count"),
            counted.connections(),
            "the worker counts the connections that the child can open"
        );
    }

    /// Python `min_size=0`: no connection stays open; another `min_size`
    /// stays open.
    #[test]
    fn the_min_size_of_a_child_pool_is_its_kept_connections() {
        assert_eq!(kept_open_of(child_pool(4, false)), KeptOpen::NoConnections);
        let pool = ChildPool {
            min_size: PoolMinSize::new(3).expect("3 is a pool min size"),
            ..child_pool(4, true)
        };
        assert_eq!(
            kept_open_of(pool),
            KeptOpen::Connections(NonZeroU32::new(3).expect("three"))
        );
    }

    /// Python `_initialize_worker_pool`: at most `max_size` connections,
    /// `CHILD_POOL_CONNECTION_WAIT_S` and `CHILD_POOL_MAX_LIFETIME_S`.
    #[test]
    fn the_child_pool_is_max_size_with_no_overflow() {
        let config = child_broker_config(URL, &ChildConnection::default(), child_pool(7, false));
        assert_eq!(config.database_url, URL);
        assert_eq!(config.session_database, SessionDatabase::SameAsDatabaseUrl);
        assert_eq!(config.pool_size, 7);
        assert_eq!(config.max_overflow, 0);
        assert!(!config.pool_pre_ping);
        assert_eq!(
            config.pool_timeout,
            perennial_core_model::manifest::WholeMicroseconds::from_secs(30)
        );
        assert_eq!(config.pool_recycle, PoolRecycle::after_seconds(300));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn check_turns_on_the_pre_ping_of_the_child_pool() {
        let config = child_broker_config(URL, &ChildConnection::default(), child_pool(1, true));
        assert_eq!(config.pool_size, 1);
        assert!(config.pool_pre_ping);
    }

    /// Python `PostgresConfig.pooled_connect_args`: the TCP settings of the
    /// parent reach each connection of the child.
    #[test]
    fn the_child_pool_takes_the_tcp_settings_of_the_parent() {
        let connection = ChildConnection {
            tcp_keepalives: TcpKeepalivesConfig::On {
                idle_seconds: KeepaliveSeconds::try_from(45_u32).expect("in bounds"),
                interval_seconds: KeepaliveSeconds::try_from(7_u32).expect("in bounds"),
                probes: KeepaliveProbes::try_from(5_u32).expect("in bounds"),
            },
            tcp_user_timeout: TcpUserTimeoutConfig::After {
                microseconds: TcpUserTimeoutMicros::try_from(1_500_000_u64).expect("in bounds"),
            },
            pool_idle_close: perennial_core_model::manifest::PoolIdleClose::Never,
            server_sessions: ServerSessions::Kept,
            statement_log: StatementLog::Off,
        };
        let config = child_broker_config(URL, &connection, child_pool(2, false));
        assert_eq!(
            config.socket_settings(),
            SocketSettings {
                keepalives: Keepalives::On {
                    idle: Duration::from_secs(45),
                    interval: Duration::from_secs(7),
                    probes: 5,
                },
                tcp_user_timeout: TcpUserTimeout::After(Duration::from_millis(1500)),
            }
        );
        assert!(!config.pgbouncer_transaction_mode());
        assert_eq!(config.session_database, SessionDatabase::SameAsDatabaseUrl);
    }

    /// Python `prepare_threshold=None` under PgBouncer transaction mode: the
    /// child's main pool sends unnamed statements, and its config names the
    /// parent's session URL, so it validates.
    #[test]
    fn transaction_mode_reaches_the_child_with_the_session_url() {
        let connection = ChildConnection {
            tcp_keepalives: TcpKeepalivesConfig::Off,
            tcp_user_timeout: TcpUserTimeoutConfig::SystemDefault,
            pool_idle_close: perennial_core_model::manifest::PoolIdleClose::Never,
            server_sessions: ServerSessions::PgBouncerTransactionMode {
                session_database_url: DatabaseUrl::new(SESSION_URL.to_owned()),
            },
            statement_log: StatementLog::Off,
        };
        let config = child_broker_config(URL, &connection, child_pool(2, false));
        assert!(config.pgbouncer_transaction_mode());
        assert_eq!(config.effective_session_database_url(), SESSION_URL);
        assert_eq!(
            config.socket_settings(),
            SocketSettings {
                keepalives: Keepalives::Off,
                tcp_user_timeout: TcpUserTimeout::SystemDefault,
            }
        );
        assert!(config.validate().is_ok());
    }

    /// A connection to a pooler is no session of the server, so nothing is saved by a wait for it.
    #[test]
    fn only_a_shared_async_child_with_kept_sessions_grows_by_need() {
        let shared_async = TaskChild::SharedAsync(SharedAsyncChild {
            seats: AsyncSeats::new(100).expect("100 async seats"),
            pool: child_pool(10, false),
            executor_threads: ExecutorThreads::new(4).expect("4 executor threads"),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .expect("15 s is a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        });
        let pooled = ServerSessions::PgBouncerTransactionMode {
            session_database_url: DatabaseUrl::new(SESSION_URL.to_owned()),
        };
        assert_eq!(growth_of(shared_async, &pooled), Growth::AtOnce);
        let Growth::ByNeed { free_size, .. } = growth_of(shared_async, &ServerSessions::Kept)
        else {
            panic!("a shared async child with kept sessions grows by need");
        };
        assert_eq!(free_size.get(), 5);
    }

    // ----- The first frame of a parent, and the boot report of a child -----

    use std::io::{Read, Write};

    use crate::worker::executor::protocol::{decode_child_frame, HEADER_BYTES, PROTOCOL_VERSION};
    use perennial_core_operations::operations::wire::frame_bounds::MAX_META_BYTES;
    use perennial_core_store::test_support::LogCapture;

    /// A frame of `meta` and `body`, with its header.
    fn frame_bytes(meta: &str, body: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(
            &u32::try_from(meta.len())
                .expect("a short meta")
                .to_be_bytes(),
        );
        bytes.extend_from_slice(
            &u64::try_from(body.len())
                .expect("a short body")
                .to_be_bytes(),
        );
        bytes.extend_from_slice(meta.as_bytes());
        bytes.extend_from_slice(body);
        bytes
    }

    /// The parent of this test process, as the worker of a child.
    fn this_parent() -> ProcessId {
        ProcessId::new(std::os::unix::process::parent_id()).expect("a parent pid in bounds")
    }

    /// A refused death signal ends nothing: one WARN line names the errno and
    /// the other guards, and the check of the parent decides.
    #[test]
    fn a_refused_death_signal_is_one_warn_line_and_the_child_goes_on() {
        let capture = LogCapture::new();
        let _default = capture.set_default();
        let watched = watch_parent_with(this_parent(), || {
            Err(io::Error::from_raw_os_error(libc::EPERM))
        });

        assert!(watched.is_ok(), "{watched:?}");
        let lines = capture.lines_starting(tracing::Level::WARN, "Child pid=");
        assert_eq!(lines.len(), 1, "{:?}", capture.events());
        let cause = io::Error::from_raw_os_error(libc::EPERM).to_string();
        assert!(lines[0].message.contains(&cause), "{lines:?}");
        assert!(lines[0].message.contains("end of its socket"), "{lines:?}");
        assert_eq!(capture.events().len(), 1, "{:?}", capture.events());
    }

    #[test]
    fn a_set_death_signal_logs_nothing_and_a_worker_that_is_not_the_parent_ends_the_child() {
        let capture = LogCapture::new();
        let _default = capture.set_default();

        assert!(watch_parent_with(this_parent(), || Ok(())).is_ok());
        let stranger = ProcessId::new(std::process::id()).expect("a pid in bounds");
        assert!(matches!(
            watch_parent_with(stranger, || Ok(())),
            Err(ChildHostExit::ParentGone)
        ));
        assert!(capture.events().is_empty(), "{:?}", capture.events());
    }

    /// The end that [`read_init`] gives for `bytes` as the first bytes of the
    /// parent, and the error lines it logged. The end and not its exit code:
    /// that code also depends on whether another test of this process began a
    /// body.
    fn init_read_of(bytes: &[u8]) -> (Option<ChildHostExit>, Vec<String>) {
        let (ours, mut theirs) = UnixStream::pair().expect("a socket pair");
        theirs.write_all(bytes).expect("the parent side writes");
        let capture = LogCapture::new();
        let _default = capture.set_default();
        let read = read_init(&ours, &mut FrameReader::new());
        let lines = capture
            .events()
            .into_iter()
            .filter(|event| event.level == tracing::Level::ERROR)
            .map(|event| event.message)
            .collect();
        (read.err(), lines)
    }

    #[test]
    fn a_header_over_the_bounds_ends_the_child_at_a_bad_frame_and_the_log_names_both_sizes() {
        let mut header = Vec::new();
        header.extend_from_slice(&(MAX_META_BYTES + 1).to_be_bytes());
        header.extend_from_slice(&7_u64.to_be_bytes());
        assert_eq!(header.len(), HEADER_BYTES);
        let (exit, lines) = init_read_of(&header);
        assert_eq!(exit, Some(BAD_FIRST_FRAME));
        let named = format!(
            "declares {} bytes of metadata and 7 bytes of body",
            MAX_META_BYTES + 1
        );
        assert!(
            lines.iter().any(
                |line| line.starts_with("Parent sent a frame over the bounds")
                    && line.contains(&named)
            ),
            "{lines:?}"
        );
    }

    #[test]
    fn a_run_frame_without_its_begin_time_ends_the_child_at_a_bad_frame_and_the_log_names_the_field(
    ) {
        let meta = concat!(
            r#"{"kind":"run","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
            r#""task_name":"t","queue_name":"default","attempt":1,"max_retries":0,"#,
            r#""worker_id":1,"claim_generation":7}"#,
        );
        let (exit, lines) = init_read_of(&frame_bytes(meta, b"{}"));
        assert_eq!(exit, Some(BAD_FIRST_FRAME));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("Parent sent a bad frame") && line.contains("begun_at")),
            "{lines:?}"
        );
    }

    #[test]
    fn an_init_frame_of_another_protocol_version_ends_the_child_at_a_mismatch() {
        for version in [1, 3, PROTOCOL_VERSION + 1] {
            let meta = format!(r#"{{"kind":"init","protocol":{version}}}"#);
            let (exit, lines) = init_read_of(&frame_bytes(&meta, b""));
            assert_eq!(
                exit,
                Some(ChildHostExit::ProtocolMismatch),
                "version {version}"
            );
            assert!(
                lines
                    .iter()
                    .any(|line| line.contains(&format!("version {version}"))),
                "version {version}: {lines:?}"
            );
        }
    }

    #[test]
    fn an_init_frame_that_names_no_protocol_ends_the_child_at_a_mismatch() {
        let (exit, _lines) = init_read_of(&frame_bytes(r#"{"kind":"init"}"#, b""));
        assert_eq!(exit, Some(ChildHostExit::ProtocolMismatch));
    }

    #[test]
    fn a_frame_of_an_unknown_kind_ends_the_child_at_a_bad_frame() {
        let (exit, lines) = init_read_of(&frame_bytes(r#"{"kind":"dance"}"#, b""));
        assert_eq!(exit, Some(BAD_FIRST_FRAME));
        assert!(lines.iter().any(|line| line.contains("dance")), "{lines:?}");
    }

    #[test]
    fn a_stop_frame_before_the_init_frame_ends_the_child_at_a_bad_frame() {
        let (exit, lines) = init_read_of(&frame_bytes(r#"{"kind":"stop"}"#, b""));
        assert_eq!(exit, Some(BAD_FIRST_FRAME));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("the first parent frame was not an init frame")),
            "{lines:?}"
        );
    }

    /// An init frame of an isolated child for a worker that serves the task
    /// `task_name`.
    fn init_of_worker(task_name: &str) -> InitFrame {
        let meta = serde_json::json!({
            "kind": "init",
            "protocol": PROTOCOL_VERSION,
            "program": {"kind": "host"},
            "log_level": "info",
            "database": null,
            "process_name": "perennial-child",
            "child_kind": {"kind": "isolated", "pool": {"min_size": 0, "max_size": 1, "check": false}},
            "start_hook": {"kind": "no_start_hook"},
            "stored_value_limit_bytes": 1_048_576,
            "sends_and_starts": "allowed",
            "notice_forwarding": "not_forwarded",
            "ended_spans": {"kind": "no_spans"},
            "served_app": {"kind": "of_client", "definitions": [
                {"kind": "task", "name": task_name, "fields": {"timeout": "0123456789abcdef"}},
            ]},
        })
        .to_string();
        let raw = frame_bytes(&meta, b"");
        let (ours, mut theirs) = UnixStream::pair().expect("a socket pair");
        theirs.write_all(&raw).expect("the parent side writes");
        read_init(&ours, &mut FrameReader::new()).expect("the init frame is read")
    }

    /// The program of a child reached the `serve` of another app: the child
    /// reports the tasks that differ, takes no run and never reports ready.
    #[test]
    fn a_child_that_serves_another_app_than_its_worker_reports_it_and_serves_nothing() {
        let init = init_of_worker("orders");
        let app = ChildApp {
            code: AppCode::of_tasks(perennial_core_model::core::TaskRegistry::new()),
            host: ChildHostFacts {
                hostname: "another-app".to_owned(),
                log_setup: ChildLogSetup::NoSetup,
                lease_end_log: LeaseEndLog::TracingEvent,
                body_scope: BodyScopeSource::Scope(BodyScope::NoScope),
                handler_child: HandlerChildApp::without_handlers(),
                event_loop: EventLoopWatch::RuntimeOnly,
                exit: ProcessExit::Standard,
                host_core: HostCoreWatch::NoHostCore,
                served_app: init_of_worker("invoices").served_app,
            },
        };
        let (ours, theirs) = UnixStream::pair().expect("a socket pair");
        let exit = boot_and_serve(app, &ours, FrameReader::new(), &init);
        assert_eq!(exit, ChildHostExit::BootFailed);
        let mut reader = FrameReader::new();
        let mut parent = &theirs;
        let Ok(raw) = read_frame(&mut parent, &mut reader) else {
            panic!("the child wrote no frame");
        };
        let Ok(ChildFrame::BootFailed(report)) = decode_child_frame(&raw.meta, raw.body) else {
            panic!("the first frame of the child is no boot failure");
        };
        assert_eq!(report.cause, ReportedBootCause::AnotherAppServed);
        let detail = report.detail.as_str();
        assert!(
            detail.contains("\"orders\"") && detail.contains("\"invoices\""),
            "{detail}"
        );
    }

    /// Every errno of the shortage table is a resource shortage of that
    /// errno, whatever the cause of the step that failed.
    #[test]
    fn an_errno_in_the_table_is_a_resource_shortage_for_each_step() {
        for step in [
            ReportedBootCause::ThreadStartRefused,
            ReportedBootCause::ChildPoolSetupFailed,
        ] {
            for (errno, shortage) in [
                (libc::EMFILE, ShortageErrno::Emfile),
                (libc::ENFILE, ShortageErrno::Enfile),
                (libc::ENOMEM, ShortageErrno::Enomem),
                (libc::EAGAIN, ShortageErrno::Eagain),
            ] {
                assert_eq!(
                    shortage_or(&io::Error::from_raw_os_error(errno), step),
                    ReportedBootCause::ResourceShortage(shortage),
                    "errno {errno} at {step:?}"
                );
            }
        }
    }

    /// An errno outside the table, and an error that is no OS error, keep
    /// the cause of the step that raised them.
    #[test]
    fn any_other_error_keeps_the_cause_of_its_step() {
        for step in [
            ReportedBootCause::ThreadStartRefused,
            ReportedBootCause::ChildPoolSetupFailed,
        ] {
            for error in [
                io::Error::from_raw_os_error(libc::ENOENT),
                io::Error::from_raw_os_error(libc::EPERM),
                io::Error::other("no socket"),
            ] {
                assert_eq!(shortage_or(&error, step), step, "{error} at {step:?}");
            }
        }
    }

    /// A refused seat thread that is no shortage is a thread-start refusal
    /// whose detail names the thread.
    #[test]
    fn a_refused_seat_thread_that_is_no_shortage_is_a_thread_start_refusal() {
        let refused = SeatThreadRefused {
            index: 1,
            seats: 4,
            source: io::Error::from_raw_os_error(libc::EPERM),
        };
        let (cause, name, detail) = BootThreadsError::SeatThread(refused).boot_report();
        assert_eq!(cause, ReportedBootCause::ThreadStartRefused);
        assert_eq!(name, "SeatThreadStartFailed");
        assert!(detail.contains("seat thread 1 of 4"), "{detail}");
    }

    /// The one frame that a child wrote before it closed its end of the
    /// socket `parent`.
    fn the_one_frame_of(mut parent: &UnixStream) -> ChildFrame {
        let mut written = Vec::new();
        let _read = parent.read_to_end(&mut written).expect("the frame is read");
        let mut reader = FrameReader::new();
        reader.read_space()[..written.len()].copy_from_slice(&written);
        reader.arrived(written.len());
        let raw = reader
            .next_frame()
            .expect("the header is inside the bounds")
            .expect("one whole frame");
        let frame = decode_child_frame(&raw.meta, raw.body).expect("the frame is well formed");
        assert!(reader.next_frame().expect("no bad header").is_none());
        frame
    }

    /// The boot report is the one frame that the parent gets: it names the
    /// cause, the error name and the detail, and the child ends with the
    /// boot-failed code. A parent that is gone ends the child as parent-gone.
    #[test]
    fn a_boot_failure_writes_its_frame_with_its_cause_name_and_detail() {
        let (ours, theirs) = UnixStream::pair().expect("a socket pair");
        let exit = boot_failed(
            &ours,
            ReportedBootCause::ThreadStartRefused,
            "ThreadStartFailed",
            "cannot start the task loop",
        );
        assert_eq!(exit, ChildHostExit::BootFailed);
        drop(ours);
        assert_eq!(
            the_one_frame_of(&theirs),
            ChildFrame::BootFailed(BootFailedFrame {
                cause: ReportedBootCause::ThreadStartRefused,
                error_name: BootErrorName::cut("ThreadStartFailed"),
                detail: BootDetail::cut("cannot start the task loop"),
            })
        );

        let (gone, peer) = UnixStream::pair().expect("a socket pair");
        drop(peer);
        assert_eq!(
            boot_failed(&gone, ReportedBootCause::ThreadStartRefused, "E", "d"),
            ChildHostExit::ParentGone
        );
    }
}
