//! The guards that a call of a client passes before anything else: where the
//! call runs, how it blocks, and whether the core waits for the calling
//! thread.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::call_form::{CallForm, HostLoopOnThread};
use crate::client_calls::callback_mark::in_host_callback;
use crate::client_calls::process_role::{process_role, thread_role, ProcessRole, ThreadRole};
use perennial_core_model::refusal::DefectCause;

/// Whether a tokio runtime is current on the calling thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeOnThread {
    /// A tokio runtime is current: the thread is a runtime thread, or a
    /// blocking-pool thread of one.
    Current,
    /// No tokio runtime is current.
    NoRuntime,
}

/// Whether the calling thread runs a host callback that the core started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostCallbackOnThread {
    /// The thread runs a host callback of the core.
    Running,
    /// The thread runs no host callback of the core.
    NotRunning,
}

/// The facts that the guards read, so a test can give each of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuardFacts {
    pub process: ProcessRole,
    pub thread: ThreadRole,
    pub runtime: RuntimeOnThread,
    pub callback: HostCallbackOnThread,
}

impl GuardFacts {
    /// The facts of the calling thread now. Reads, starts nothing.
    pub fn of_calling_thread() -> GuardFacts {
        GuardFacts {
            process: process_role(),
            thread: thread_role(),
            runtime: match tokio::runtime::Handle::try_current() {
                Ok(_handle) => RuntimeOnThread::Current,
                Err(_no_runtime) => RuntimeOnThread::NoRuntime,
            },
            callback: match in_host_callback() {
                true => HostCallbackOnThread::Running,
                false => HostCallbackOnThread::NotRunning,
            },
        }
    }
}

/// The first guard that the call of `form` breaks under `facts`, in this
/// order: a call inside a task child process; a blocking call on a thread
/// that runs an event loop (the host reports its own loop, the core reads its
/// runtime); a call inside a host callback. A client with a runtime of its
/// own calls this with [`CallForm::Blocking`] on the calling thread before it
/// enters the runtime, and runs the call as [`CallForm::BlockingOnOwnRuntime`].
/// Pure.
///
/// Errors: the [`DefectCause`] of the broken guard.
pub fn check_call_guards(facts: GuardFacts, form: CallForm) -> Result<(), DefectCause> {
    if facts.process == ProcessRole::RunsTaskBodies {
        return Err(DefectCause::AppCallInsideWorkerChildProcess);
    }
    let blocks_a_loop = match (form, facts.runtime, facts.thread) {
        (CallForm::Async | CallForm::BlockingOnOwnRuntime, _, _) => false,
        (CallForm::Blocking(HostLoopOnThread::LoopRuns), _, _) => true,
        (CallForm::Blocking(HostLoopOnThread::NoLoop), RuntimeOnThread::NoRuntime, _) => false,
        (
            CallForm::Blocking(HostLoopOnThread::NoLoop),
            RuntimeOnThread::Current,
            ThreadRole::BlockingTaskBody,
        ) => false,
        (
            CallForm::Blocking(HostLoopOnThread::NoLoop),
            RuntimeOnThread::Current,
            ThreadRole::Other,
        ) => true,
    };
    if blocks_a_loop {
        return Err(DefectCause::BlockingClientOnEventLoop);
    }
    match facts.callback {
        HostCallbackOnThread::Running => Err(DefectCause::ClientCallInsideHostCallback),
        HostCallbackOnThread::NotRunning => Ok(()),
    }
}

#[cfg(test)]
mod tests;
