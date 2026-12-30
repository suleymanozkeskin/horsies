//! How a call of a client waits: awaited, or on a blocked thread.

/// Whether the host event loop runs on the thread of a blocking call. The
/// host gives this one fact; the core decides what it means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostLoopOnThread {
    /// No event loop of the host runs on the calling thread.
    NoLoop,
    /// An event loop of the host runs on the calling thread.
    LoopRuns,
}

/// The form of a call of a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallForm {
    /// The call is awaited.
    Async,
    /// The calling thread blocks until the call ends.
    Blocking(HostLoopOnThread),
    /// The calling thread blocks on a runtime that the client owns, and the
    /// call runs on that runtime. The client read the guards of the calling
    /// thread with [`CallForm::Blocking`] before it entered its runtime
    /// ([`check_call_guards`] with [`GuardFacts::of_calling_thread`]). Inside
    /// the call, the thread is a thread of the client's own runtime, so the
    /// call makes no check of the loop or of the runtime of the thread.
    BlockingOnOwnRuntime,
}
