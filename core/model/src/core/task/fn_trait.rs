use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::core::task::error::TaskError;
use crate::core::task::result_blocks::{ResultBlocks, ResultOverBound};

/// Type-erased result from task execution.
///
/// - `Ok`: the serialized value, as result blocks.
/// - `OverBound`: the serialized value passed the bound of its result blocks,
///   and the encode stopped there. The child host writes the run's
///   `RESULT_TOO_LARGE` with its own bound
///   ([`crate::core::task::MAX_RESULT_VALUE_BYTES`]); a client does not build
///   that error.
/// - `Err`: the task's own error.
/// - `StopRequested`: the body saw the stop request of its run and returns at
///   it. What the run becomes depends on the stop that the child signalled:
///   an operator cancel (or a wake-up time limit) ends the run `Cancelled`
///   with the cause of the cancel; a worker drain releases the begun attempt
///   to the queue, with no retry used; no stop signalled at the return is a
///   defect of the body, which ends the attempt with `UNHANDLED_EXCEPTION`.
#[derive(Debug)]
pub enum RawTaskResult {
    Ok(ResultBlocks),
    OverBound(ResultOverBound),
    Err(TaskError),
    StopRequested,
}

/// The body of an async task: the code that a client registers and the core
/// calls for each attempt of a run of the task.
///
/// Contract:
/// - `args` is the plain input of the run: the JSON text that the client's
///   encoder wrote at the send (the value codec, if any, has run already).
/// - The answer is the attempt's result: the JSON text of the output in
///   result blocks ([`RawTaskResult::Ok`]), the output that passed the bound
///   of its blocks ([`RawTaskResult::OverBound`]), or the task's own error
///   ([`RawTaskResult::Err`]).
/// - The core runs the future on the runtime of the child that holds the
///   attempt. A panic of the body ends the attempt with the error
///   `UNHANDLED_EXCEPTION`, whose exception record names the panic.
/// - The core may drop the future at a cancel or a deadline (the cancel rounds
///   of the child). The body holds no state that must outlive the attempt.
pub trait AsyncTaskFn: Send + Sync + 'static {
    /// Runs one attempt with the plain input `args`. The body owns `args`: the input moves into it, with no copy.
    fn execute(&self, args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>>;

    /// Where the body begins, and so who notes in a child that a body of a run
    /// began ([`crate::core::body_in_process`]). Default: in the future that
    /// [`Self::execute`] gives, as a Rust body does.
    fn body_start(&self) -> AsyncBodyStart {
        AsyncBodyStart::InTheFuture
    }
}

/// Where the body of an async task begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsyncBodyStart {
    /// The body runs in the future that [`AsyncTaskFn::execute`] gives: it
    /// begins when the core polls that future, and the core notes it.
    InTheFuture,
    /// The future gives the body to an event loop of the host (Python
    /// `asyncio`, the JavaScript thread), where it begins after a wait, or never
    /// when its start is refused or dropped. The host notes it where its loop
    /// begins it.
    OnTheHostLoop,
}

/// Why a seat of the host cannot start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostSeatRefused {
    pub cause: String,
}

/// The start of a seat of the host: it ends when the seat is ready and belongs
/// to the run that waits, or when the seat cannot start. The core may drop it
/// at a cancel or at the bound of a start. The host then keeps a seat that
/// becomes ready later for the next run.
pub type HostSeatStart = Pin<Box<dyn Future<Output = Result<(), HostSeatRefused>> + Send>>;

/// The seat of the host that a run of a blocking body needs.
pub enum HostSeat {
    /// The body runs on the thread that calls it.
    NotNeeded,
    /// A seat was ready, and it belongs to the run now.
    Ready,
    /// No seat was ready: the run waits for this start.
    Starting(HostSeatStart),
}

/// The body of a blocking task: as [`AsyncTaskFn`], for a body that blocks
/// its thread. The core runs it on a blocking thread of the child
/// (`spawn_blocking`), or on the thread of its seat in a shared thread child.
pub trait BlockingTaskFn: Send + Sync + 'static {
    /// Runs one attempt with the plain input `args`. The body owns `args`: the input moves into it, with no copy.
    fn execute(&self, args: Vec<u8>) -> RawTaskResult;

    /// Takes the seat of the host for one run, before its body starts. The time
    /// limit of the run does not count the start of a seat.
    fn take_host_seat(&self) -> HostSeat {
        HostSeat::NotNeeded
    }

    /// Gives back the seat that a run took with [`Self::take_host_seat`]. The
    /// core calls it once for each seat that a run held, after the body ended.
    fn return_host_seat(&self) {}
}

/// What the core reads of a registered task besides its body.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskMetadata {
    /// The module that defines the task: the `module` of the exception
    /// record of a panic of its body.
    pub module: TaskModule,
}

/// The Rust module that defines a task.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TaskModule {
    /// `module_path!()` where the task is defined.
    Path(&'static str),
    /// A registration that names no module, such as a hand-written
    /// [`RegisteredTask`]. The exception record of a panic then has an
    /// empty `module`.
    #[default]
    NotGiven,
}

impl TaskMetadata {
    /// The metadata of a task defined in `module_path`. The task macros pass
    /// `module_path!()`.
    pub const fn in_module(module_path: &'static str) -> Self {
        Self {
            module: TaskModule::Path(module_path),
        }
    }
}

/// A registered task: either async or blocking.
///
/// The worker dispatches based on this variant:
/// - `Async` → `tokio::spawn`
/// - `Blocking` → `tokio::task::spawn_blocking`
///
/// Uses `Arc` internally so the worker can clone task functions
/// into spawned tasks without moving them out of the registry.
#[derive(Clone)]
pub enum RegisteredTask {
    Async {
        task: Arc<dyn AsyncTaskFn>,
        metadata: TaskMetadata,
    },
    Blocking {
        task: Arc<dyn BlockingTaskFn>,
        metadata: TaskMetadata,
    },
}

impl std::fmt::Debug for RegisteredTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Async { .. } => write!(f, "RegisteredTask::Async(...)"),
            Self::Blocking { .. } => write!(f, "RegisteredTask::Blocking(...)"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::task::error::{OperationalCode, TaskError};

    /// The bytes of an ok result.
    fn ok_bytes(result: RawTaskResult) -> Vec<u8> {
        match result {
            RawTaskResult::Ok(blocks) => blocks.into_vec(),
            RawTaskResult::OverBound(over) => panic!("the result was over the bound: {over}"),
            RawTaskResult::Err(error) => panic!("the task failed: {error:?}"),
            RawTaskResult::StopRequested => panic!("the task returned at a stop request"),
        }
    }

    struct DummyAsync;

    impl AsyncTaskFn for DummyAsync {
        fn execute(
            &self,
            args: Vec<u8>,
        ) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
            Box::pin(async move { RawTaskResult::Ok(ResultBlocks::from_vec(args)) })
        }
    }

    struct DummyBlocking;

    impl BlockingTaskFn for DummyBlocking {
        fn execute(&self, args: Vec<u8>) -> RawTaskResult {
            RawTaskResult::Ok(ResultBlocks::from_vec(args))
        }
    }

    #[test]
    fn async_task_executes() {
        let task = DummyAsync;
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let input = b"hello".to_vec();
        let ptr = input.as_ptr();
        let result = rt.block_on(task.execute(input));
        let out = ok_bytes(result);
        assert_eq!(out, b"hello");
        assert_eq!(out.as_ptr(), ptr);
    }

    #[test]
    fn blocking_task_executes() {
        let task = DummyBlocking;
        let input = b"world".to_vec();
        let ptr = input.as_ptr();
        let result = task.execute(input);
        let out = ok_bytes(result);
        assert_eq!(out, b"world");
        assert_eq!(out.as_ptr(), ptr);
    }

    #[test]
    fn blocking_task_can_return_error() {
        struct FailingTask;
        impl BlockingTaskFn for FailingTask {
            fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
                RawTaskResult::Err(TaskError::built_in(
                    OperationalCode::UnhandledException,
                    "something broke",
                ))
            }
        }

        let task = FailingTask;
        let result = task.execute(Vec::new());
        assert!(matches!(result, RawTaskResult::Err(_)));
    }
}
