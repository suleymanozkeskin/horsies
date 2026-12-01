//! Exit codes of child processes: part of the protocol. The supervisor reads
//! them to name how a child ended; the Python child and the Rust child host
//! exit with them. Codes 77 and 79 belong to the worker process itself
//! ([`crate::worker::runner_beats::RUNNER_HEARTBEAT_LOST_EXIT_CODE`],
//! [`crate::worker::liveness::LIVENESS_LOCK_LOST_EXIT_CODE`]); no child uses
//! them. Code 82 is kept for the worker process too.

/// The parent is gone: the socket reached EOF, or the parent-death check
/// found another parent.
pub const PARENT_GONE_EXIT_CODE: i32 = 71;
/// The parent sent a frame over the bounds, or a malformed frame.
pub const BAD_PARENT_FRAME_EXIT_CODE: i32 = 72;
/// The child program got arguments it cannot use.
pub const BAD_ARGUMENTS_EXIT_CODE: i32 = 73;
/// After a stop frame, threads of the task loop's executor still ran; the
/// child left without waiting for them.
pub const STOPPED_WITH_EXECUTOR_THREADS_EXIT_CODE: i32 = 74;
/// The boot failed, after a `boot_failed` frame that names the cause.
pub const BOOT_FAILED_EXIT_CODE: i32 = 75;
/// A forked child did not reach the worker as its parent in time.
pub const REPARENT_FAILED_EXIT_CODE: i32 = 76;
/// The init frame named another protocol version than the child speaks.
pub const PROTOCOL_MISMATCH_EXIT_CODE: i32 = 78;
/// The core of the child stopped (a panic in a core background task), or
/// the process was forked after its core started. The child ends itself at
/// its next core call: at the start of a task, after it reported the stop
/// with `OWNERSHIP_UNCONFIRMED` so that the worker released the claim (no
/// attempt charged); after a task body, with no report, so that the
/// crashed-child path and the retry policy of the task apply. The child's
/// last log line names the cause. A child that ends with this code while it
/// holds no task is replaced.
pub const CORE_STOPPED_EXIT_CODE: i32 = 80;
/// The resident memory of a shared thread child went above its
/// `recycle_above` limit while it ran. The child ends itself. The worker
/// reads the end as a memory recycle ([`ReplaceReason::MemoryLimit`](crate::events::ReplaceReason)),
/// not as a crash of the child. A run that the child held is lost with it:
/// it takes the path of a lost child, as the retry policy of its task says.
pub const MEMORY_LIMIT_EXIT_CODE: i32 = 81;
/// The claim lease of the child ended while it held a run: the parent
/// confirmed none of the claims of its runs within its fail-closed window
/// (the parent stopped or stalled), so the reaper may soon recover their
/// rows. The child ends itself with every run it holds. The worker writes
/// the crash end of each run, as for any lost child; the fence decides.
pub const CLAIM_LEASE_ENDED_EXIT_CODE: i32 = 83;
/// A start hook of the child failed or hung.
pub const CHILD_HOOK_FAILED_EXIT_CODE: i32 = 173;

/// An exit code with a meaning in the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildExitCode {
    ParentGone,
    BadParentFrame,
    BadArguments,
    StoppedWithExecutorThreads,
    BootFailed,
    ReparentFailed,
    ProtocolMismatch,
    CoreStopped,
    MemoryLimit,
    ClaimLeaseEnded,
    ChildHookFailed,
}

impl ChildExitCode {
    /// Every code of the protocol, for checks over the whole set.
    pub const ALL: [Self; 11] = [
        Self::ParentGone,
        Self::BadParentFrame,
        Self::BadArguments,
        Self::StoppedWithExecutorThreads,
        Self::BootFailed,
        Self::ReparentFailed,
        Self::ProtocolMismatch,
        Self::CoreStopped,
        Self::MemoryLimit,
        Self::ClaimLeaseEnded,
        Self::ChildHookFailed,
    ];

    pub fn code(self) -> i32 {
        match self {
            Self::ParentGone => PARENT_GONE_EXIT_CODE,
            Self::BadParentFrame => BAD_PARENT_FRAME_EXIT_CODE,
            Self::BadArguments => BAD_ARGUMENTS_EXIT_CODE,
            Self::StoppedWithExecutorThreads => STOPPED_WITH_EXECUTOR_THREADS_EXIT_CODE,
            Self::BootFailed => BOOT_FAILED_EXIT_CODE,
            Self::ReparentFailed => REPARENT_FAILED_EXIT_CODE,
            Self::ProtocolMismatch => PROTOCOL_MISMATCH_EXIT_CODE,
            Self::CoreStopped => CORE_STOPPED_EXIT_CODE,
            Self::MemoryLimit => MEMORY_LIMIT_EXIT_CODE,
            Self::ClaimLeaseEnded => CLAIM_LEASE_ENDED_EXIT_CODE,
            Self::ChildHookFailed => CHILD_HOOK_FAILED_EXIT_CODE,
        }
    }

    /// The meaning of `code`, or `None` for a code outside the protocol.
    pub fn from_code(code: i32) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.code() == code)
    }
}
