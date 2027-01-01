//! The tokio runtime of a process. The core starts it at its first use in
//! the process and checks the process id at each use.
//!
//! The pools and the listener open and drive their connections on this
//! runtime; the one exception is the pool of the runner heartbeats, whose
//! connection runs on the runtime of its writer's own thread. A
//! tokio-postgres connection lives only while the task that drives it
//! lives, so a connection opened on the runtime of a caller would end with
//! that runtime. On the process runtime, the connections of an app
//! serve every runtime and every thread of the process: a second
//! `#[tokio::main]`, a test runtime, a blocking call.
//!
//! - An entry point may set the shape of the runtime before its first use
//!   ([`shape_process_runtime`]): the Python bridge (2 workers, its log
//!   dispatch on each thread), the Rust child host (the threads of its child
//!   kind). Without one, the runtime has the producer shape.
//! - A use in a process whose id differs from the stamp is refused with
//!   [`ProcessRuntimeRefusal::ForkedAfterStart`]: the process was forked
//!   without `exec` after the runtime started, and tokio does not support a
//!   runtime in such a child. The inherited runtime is never dropped: it
//!   lives in a static.

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use tokio::runtime::{Handle, Runtime};
use tokio::task::JoinHandle;

use perennial_core_model::thread_end::{thread_begins, thread_ends};

/// Worker threads of the runtime of a producer process. Two gave the same
/// single-call latency as eight in the bridge measurement, and an idle
/// producer keeps one OS thread per worker.
pub const PRODUCER_WORKER_THREADS: NonZeroUsize = match NonZeroUsize::new(2) {
    Some(threads) => threads,
    None => panic!("2 is not zero"),
};

/// Upper bound of the blocking pool of a producer runtime. The driver uses
/// it for host name lookups.
pub const PRODUCER_MAX_BLOCKING_THREADS: NonZeroUsize = match NonZeroUsize::new(16) {
    Some(threads) => threads,
    None => panic!("16 is not zero"),
};

/// Name of the threads of a producer runtime.
pub const PRODUCER_THREAD_NAME: &str = "perennial-core";

/// Stack of each thread of the process runtime (the worker threads and the
/// blocking threads): 8 MiB, the default stack of a Linux main thread
/// (`ulimit -s`).
///
/// A stack that is too small is a crash, not a slow run: the thread overruns
/// its guard page and the OS ends the process with a signal. So this is a
/// correctness bound. Tokio's default of 2 MiB is too small: in a debug
/// build each `async` frame keeps a slot for every future that it builds
/// inline, and the deepest paths of an engine hold 100 to 200 KB in one frame.
///
/// Measured need, debug build, Linux x86_64, smallest size that passes:
/// - the wake-up of a graph with three levels of nested joins, run by the
///   test runtime: 2,048 KiB overflows, 2,112 KiB passes, measured with
///   the large futures of the core inline;
/// - the apply of a held signal-or-start, from the relay down to the first
///   statement, with the large futures of the relay and the held call boxed:
///   640 KiB overflows, 704 KiB passes (with those futures inline: 896 KiB and
///   960 KiB; margin 11.6 times at 8 MiB);
/// - the whole chain of a worker for a held signal-or-start, from its serve
///   to the first statement: 2,108,928 bytes with the futures inline (read from
///   the frame prologues of the debug build); `run_services`, `boot_worker`, and
///   the relay/held-call/wake-up boundaries are boxed and guarded by
///   `deny(clippy::large_futures)` (`future-size-threshold = 16384`);
/// - the TypeScript graph integration test with nested joins
///   (`durable_and_graph.test.ts`, Bun): 2,048 KiB ends in SIGSEGV (exit 139,
///   inside the nested-joins test), 2,112 KiB passes (8/8, confirmed across
///   three runs; margin 3.9 times at 8 MiB; not re-measured on perennial-build
///   because `clients/typescript/node_modules` is absent).
///
/// Margin: 8 MiB is at least 3.8 times the deepest measured need (2.1 MiB),
/// so the 8 MiB value stays. The
/// tests `a_graph_with_nested_joins_completes_on_threads_of_half_the_runtime_stack`
/// and `a_held_signal_or_start_is_applied_on_threads_of_half_the_runtime_stack`
/// run the two deepest paths on threads of half of this size, so a change
/// that doubles the stack use of either path fails a test before it crashes
/// a worker. A larger stack reserves more address space for each thread and
/// touches only the pages that a call uses.
pub const RUNTIME_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;

/// What each thread of the runtime runs when it starts.
#[derive(Clone)]
pub enum ThreadStart {
    Nothing,
    /// For example the bridge's log dispatch, so that the core's `tracing`
    /// events of every runtime thread reach Python `logging`.
    Run(Arc<dyn Fn() + Send + Sync>),
}

/// How the runtime of the process is built.
#[derive(Clone)]
pub struct RuntimeShape {
    pub worker_threads: NonZeroUsize,
    pub max_blocking_threads: NonZeroUsize,
    pub thread_name: &'static str,
    pub on_thread_start: ThreadStart,
}

impl RuntimeShape {
    /// The shape of a producer process, the default.
    pub fn producer() -> Self {
        Self {
            worker_threads: PRODUCER_WORKER_THREADS,
            max_blocking_threads: PRODUCER_MAX_BLOCKING_THREADS,
            thread_name: PRODUCER_THREAD_NAME,
            on_thread_start: ThreadStart::Nothing,
        }
    }
}

/// How [`shape_process_runtime`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShapeOutcome {
    /// The runtime will start with this shape.
    Shaped,
    /// The runtime runs already, with the shape it started with; the new
    /// shape is not used.
    AlreadyRunning,
}

/// The OS error code of a failed start, when the failure was one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsErrorCode {
    Code(i32),
    NotAnOsError,
}

/// Why the runtime of the process cannot be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProcessRuntimeRefusal {
    /// The runtime started in process `core_pid`; this process is a fork of
    /// it without `exec`. It does not clear in this process.
    #[error(
        "the core runtime started in process {core_pid}, and this process ({this_pid}) is a fork \
         of it without exec; start the process again with exec instead of fork"
    )]
    ForkedAfterStart { core_pid: u32, this_pid: u32 },
    /// The OS refused the runtime's threads. A later use tries again.
    #[error("the core runtime could not start: {cause}")]
    StartFailed {
        cause: String,
        os_error: OsErrorCode,
    },
}

/// The started runtime of the process, stamped with the process id.
pub struct ProcessRuntime {
    pid: u32,
    runtime: Runtime,
}

impl ProcessRuntime {
    /// The id of the process that started the runtime.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn handle(&self) -> &Handle {
        self.runtime.handle()
    }

    /// The runtime, for an entry point that blocks on it (`block_on`).
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }
}

/// The state of the runtime in this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessRuntimeStatus {
    NotStarted,
    Running,
    /// The runtime started in a parent process and this process is its fork.
    Inherited,
}

static RUNTIME: OnceLock<ProcessRuntime> = OnceLock::new();
/// The shape an entry point set; the start reads it.
static SHAPE: Mutex<Option<RuntimeShape>> = Mutex::new(None);
/// Held by a start and by a shape, so a shape cannot change during a start.
static START_LOCK: Mutex<()> = Mutex::new(());

/// Set the shape of the runtime before its first use. Starts nothing.
pub fn shape_process_runtime(shape: RuntimeShape) -> ShapeOutcome {
    // The locks guard no data a panic can break.
    let _start = START_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    if RUNTIME.get().is_some() {
        return ShapeOutcome::AlreadyRunning;
    }
    *SHAPE.lock().unwrap_or_else(PoisonError::into_inner) = Some(shape);
    ShapeOutcome::Shaped
}

/// The runtime of this process. Starts it at the first use, with the shape
/// an entry point set or the producer shape.
///
/// Errors: [`ProcessRuntimeRefusal::ForkedAfterStart`] in a fork of the
/// process that started it; [`ProcessRuntimeRefusal::StartFailed`] when the
/// OS refused its threads (a later use tries again).
pub fn process_runtime() -> Result<&'static ProcessRuntime, ProcessRuntimeRefusal> {
    let runtime = match RUNTIME.get() {
        Some(runtime) => runtime,
        None => start()?,
    };
    let this_pid = std::process::id();
    match runtime.pid == this_pid {
        true => Ok(runtime),
        false => Err(ProcessRuntimeRefusal::ForkedAfterStart {
            core_pid: runtime.pid,
            this_pid,
        }),
    }
}

/// Spawn `future` on the runtime of this process.
///
/// Errors: the [`ProcessRuntimeRefusal`] of [`process_runtime`]; nothing
/// was spawned then.
pub fn spawn_on_process_runtime<F>(
    future: F,
) -> Result<JoinHandle<F::Output>, ProcessRuntimeRefusal>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    Ok(process_runtime()?.handle().spawn(future))
}

/// The state of the runtime in this process. Starts nothing.
pub fn process_runtime_status() -> ProcessRuntimeStatus {
    match RUNTIME.get() {
        None => ProcessRuntimeStatus::NotStarted,
        Some(runtime) => match runtime.pid == std::process::id() {
            true => ProcessRuntimeStatus::Running,
            false => ProcessRuntimeStatus::Inherited,
        },
    }
}

fn start() -> Result<&'static ProcessRuntime, ProcessRuntimeRefusal> {
    let _start = START_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let shape = SHAPE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .unwrap_or_else(RuntimeShape::producer);
    let runtime = build_runtime(&shape)?;
    // The start lock is held and the cell is empty, so this stores `runtime`.
    Ok(RUNTIME.get_or_init(|| ProcessRuntime {
        pid: std::process::id(),
        runtime,
    }))
}

/// Builds a runtime of `shape`: the one of the process, or the one of a task
/// child that lives in the process of its parent. Each thread of it tells its end
/// ([`perennial_core_model::thread_end`]), also a blocking thread that ends because it
/// has no work for a time.
///
/// Errors: [`ProcessRuntimeRefusal::StartFailed`]; no runtime runs then.
pub fn build_runtime(shape: &RuntimeShape) -> Result<Runtime, ProcessRuntimeRefusal> {
    let on_thread_start = shape.on_thread_start.clone();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(shape.worker_threads.get())
        .max_blocking_threads(shape.max_blocking_threads.get())
        .thread_name(shape.thread_name)
        .thread_stack_size(RUNTIME_THREAD_STACK_BYTES)
        .enable_all()
        .on_thread_start(move || {
            thread_begins();
            match &on_thread_start {
                ThreadStart::Nothing => {}
                ThreadStart::Run(on_start) => on_start(),
            }
        })
        .on_thread_stop(thread_ends)
        .build()
        .map_err(|error| ProcessRuntimeRefusal::StartFailed {
            cause: error.to_string(),
            os_error: match error.raw_os_error() {
                Some(code) => OsErrorCode::Code(code),
                None => OsErrorCode::NotAnOsError,
            },
        })
}

#[cfg(test)]
mod tests {
    use std::thread::{self, ThreadId};

    use perennial_core_model::thread_end::before_this_thread_ends;

    use super::*;

    /// The runtime is the process's: a use starts it once, and every later
    /// use gives the same one. The tests of the core share it.
    #[test]
    fn every_use_gives_the_one_runtime_of_the_process() {
        let first = process_runtime().expect("the runtime starts");
        let second = process_runtime().expect("the runtime runs");
        assert!(std::ptr::eq(first, second));
        assert_eq!(first.pid(), std::process::id());
        assert_eq!(process_runtime_status(), ProcessRuntimeStatus::Running);
        assert_eq!(
            shape_process_runtime(RuntimeShape::producer()),
            ShapeOutcome::AlreadyRunning
        );
    }

    /// #1403: a connection-like task on the process runtime outlives the
    /// runtime of the caller that started it, and serves a second runtime
    /// and a plain thread.
    #[test]
    fn work_on_the_process_runtime_outlives_the_runtime_of_its_caller() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<u32>();
        let (answers, mut answered) = tokio::sync::mpsc::unbounded_channel::<u32>();
        let first = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a caller runtime starts");
        #[expect(
            clippy::async_yields_async,
            reason = "the block hands out the handle of the driver; the test keeps it, not its end"
        )]
        let _driver = first.block_on(async {
            spawn_on_process_runtime(async move {
                while let Some(value) = receiver.recv().await {
                    let _sent = answers.send(value + 1);
                }
            })
            .expect("the process runtime runs")
        });
        drop(first);

        let second = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a second caller runtime starts");
        sender.send(1).expect("the driver still runs");
        assert_eq!(second.block_on(answered.recv()), Some(2));

        let thread_sender = sender.clone();
        std::thread::spawn(move || thread_sender.send(41).expect("the driver still runs"))
            .join()
            .expect("the thread ends");
        assert_eq!(answered.blocking_recv(), Some(42));
    }

    /// Both kinds of its threads, a worker and a blocking one, run the work that was left
    /// with them, and the start hook of the shape runs on each.
    #[test]
    fn each_thread_of_a_runtime_begins_with_the_hook_of_its_shape_and_tells_its_end() {
        static ENDED: Mutex<Vec<ThreadId>> = Mutex::new(Vec::new());
        fn note_the_end() {
            let mut ended = ENDED.lock().expect("the list of the test");
            ended.push(thread::current().id());
        }
        fn leave_work() -> ThreadId {
            before_this_thread_ends(note_the_end).expect("the thread tells its end");
            thread::current().id()
        }

        let (starts, started) = std::sync::mpsc::channel::<ThreadId>();
        let shape = RuntimeShape {
            worker_threads: NonZeroUsize::MIN,
            on_thread_start: ThreadStart::Run(Arc::new(move || {
                let _sent = starts.send(thread::current().id());
            })),
            ..RuntimeShape::producer()
        };
        let runtime = build_runtime(&shape).expect("the runtime starts");
        let used = runtime.block_on(async {
            let worker = tokio::spawn(async { leave_work() });
            let blocking = tokio::task::spawn_blocking(leave_work);
            [worker.await, blocking.await].map(|ran| ran.expect("the work is left"))
        });
        assert_ne!(used[0], used[1]);

        // It waits for the end of each thread.
        drop(runtime);
        let started = started.try_iter().collect::<Vec<_>>();
        let ended = ENDED.lock().expect("the list of the test");
        assert_eq!(ended.len(), used.len());
        assert!(used
            .iter()
            .all(|id| ended.contains(id) && started.contains(id)));
    }

    #[test]
    fn a_refusal_names_both_processes() {
        let refusal = ProcessRuntimeRefusal::ForkedAfterStart {
            core_pid: 10,
            this_pid: 11,
        };
        let text = refusal.to_string();
        assert!(
            text.contains("process 10") && text.contains("(11)"),
            "{text}"
        );
    }

    #[test]
    fn the_fork_refusal_names_exec_and_no_client_start_method() {
        let text = ProcessRuntimeRefusal::ForkedAfterStart {
            core_pid: 10,
            this_pid: 11,
        }
        .to_string();
        assert!(
            text.contains("without exec; start the process again with exec instead of fork"),
            "{text}"
        );
        assert!(
            !text.contains("spawn") && !text.contains("forkserver"),
            "{text}"
        );
    }
}
