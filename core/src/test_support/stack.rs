//! Runs a future on threads of a stack size that the test chooses, to check
//! that a deep path of the engine fits the stack that the process runtime
//! gives its threads.
//!
//! A path that does not fit overruns the stack and the OS ends the test
//! process with a signal: a failed check is a crash of the test binary, the
//! way the same overrun is a crash of a worker.

use std::future::Future;

/// The stack of the threads that the deep-path tests run on: half the stack of the process runtime
/// threads, so a path that fits keeps the other half for the chain that a worker adds above it.
pub(crate) const HALF_RUNTIME_STACK_BYTES: usize =
    crate::process_runtime::RUNTIME_THREAD_STACK_BYTES / 2;

/// Runs `future` to its end and returns its output. The calling thread of
/// the future and every worker thread of its runtime have `stack_bytes` of
/// stack. Blocks the caller until the future ends. A panic of the future
/// panics the caller.
///
/// The runtime has two worker threads, as the producer runtime of the
/// process ([`crate::process_runtime::PRODUCER_WORKER_THREADS`]).
pub(crate) fn block_on_with_stack<F>(stack_bytes: usize, future: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    let ended = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(stack_bytes)
            .spawn_scoped(scope, || {
                // The runtime lives and ends on this thread, which no runtime drives, so its end may block.
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(crate::process_runtime::PRODUCER_WORKER_THREADS.get())
                    .thread_stack_size(stack_bytes)
                    .enable_all()
                    .build()
                    .unwrap_or_else(|error| {
                        panic!("the runtime of {stack_bytes} stack bytes starts: {error}")
                    });
                runtime.block_on(future)
            })
            .unwrap_or_else(|error| {
                panic!("the thread of {stack_bytes} stack bytes starts: {error}")
            })
            .join()
    });
    match ended {
        Ok(output) => output,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}
