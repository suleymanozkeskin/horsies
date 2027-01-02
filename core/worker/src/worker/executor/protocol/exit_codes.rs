//! Exit codes of child processes: part of the protocol. The supervisor reads
//! them to name how a child ended; the Python child and the Rust child host
//! exit with them. Codes 77 and 79 belong to the worker process itself
//! ([`crate::worker::runner_beats::RUNNER_HEARTBEAT_LOST_EXIT_CODE`],
//! [`crate::worker::liveness::LIVENESS_LOCK_LOST_EXIT_CODE`]); no child uses
//! them. Code 82 is kept for the worker process too.

use perennial_core_model::core::body_in_process::{body_in_process, BodyInProcess};

/// The parent is gone: the socket reached EOF, or the parent-death check
/// found another parent. A parent that lives can see this code too: a body that
/// closes every descriptor of its process closes the socket of the child. The
/// slot then treats the exit as any other death of the child, and boots a new
/// one; it is no reason to stop the worker.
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
/// the process was forked after its core started (`exit_kind = 2,
/// exit_value = 80`). A child that ends with this code while it holds no
/// occupant is replaced; its occupants are settled by its exit.
pub const CORE_STOPPED_EXIT_CODE: i32 = 80;
/// The resident memory of a shared thread child went above its
/// `recycle_above` limit while it ran. The child ends itself.
pub const MEMORY_LIMIT_EXIT_CODE: i32 = 81;
/// The monotonic seat occupant lease of the child expired while it held at
/// least one occupant (`ended_how = 24`, not blamed).
pub const RUN_LEASE_ENDED_EXIT_CODE: i32 = 83;
/// The workflow engine of a wake-up panicked outside the wake-up's body (a
/// defect of the core; the body's own panic is caught in the engine): the
/// child sent no end of the wake-up, wrote its queued frames, logged the
/// panic and ended itself. Its own code, not [`CORE_STOPPED_EXIT_CODE`]:
/// the two causes never share one code. The worker settles the wake-up and
/// every other occupant by the exit (`exit_kind = 3, exit_value = 84`).
pub const ENGINE_PANICKED_EXIT_CODE: i32 = 84;
/// A seat of a thread child was lost while the child held runs: a seat worker
/// thread ended, failed, broke its protocol or could not start, or the
/// bridge failed to hand a run to its seat. The seat is a part of the child,
/// so the child ends itself; every run that it holds is lost with it and
/// takes the blame rule of a lost child (no second blame rule for seats).
/// Its own code, not [`CORE_STOPPED_EXIT_CODE`] and not
/// [`RUN_LEASE_ENDED_EXIT_CODE`]: the causes never share one code.
pub const SEAT_LOST_EXIT_CODE: i32 = 85;
/// A defect of Perennial that ends the child with 80, 84 or 72 came before any
/// body of a run began in the child ([`DefectExit`]): no code of a run can have
/// caused it, so the worker blames no run. Its own code: after a body began, the
/// child ends with the code of the defect, and the worker blames a lone run of a
/// fresh child.
pub const DEFECT_BEFORE_ANY_BODY_EXIT_CODE: i32 = 86;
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
    RunLeaseEnded,
    EnginePanicked,
    SeatLost,
    DefectBeforeAnyBody,
    ChildHookFailed,
}

impl ChildExitCode {
    /// Every code of the protocol, for checks over the whole set.
    pub const ALL: [Self; 14] = [
        Self::ParentGone,
        Self::BadParentFrame,
        Self::BadArguments,
        Self::StoppedWithExecutorThreads,
        Self::BootFailed,
        Self::ReparentFailed,
        Self::ProtocolMismatch,
        Self::CoreStopped,
        Self::MemoryLimit,
        Self::RunLeaseEnded,
        Self::EnginePanicked,
        Self::SeatLost,
        Self::DefectBeforeAnyBody,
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
            Self::RunLeaseEnded => RUN_LEASE_ENDED_EXIT_CODE,
            Self::EnginePanicked => ENGINE_PANICKED_EXIT_CODE,
            Self::SeatLost => SEAT_LOST_EXIT_CODE,
            Self::DefectBeforeAnyBody => DEFECT_BEFORE_ANY_BODY_EXIT_CODE,
            Self::ChildHookFailed => CHILD_HOOK_FAILED_EXIT_CODE,
        }
    }

    /// The meaning of `code`, or `None` for a code outside the protocol.
    pub fn from_code(code: i32) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.code() == code)
    }
}

/// A defect of Perennial that ends a child: its core stopped, the engine of a
/// wake-up panicked, or the parent sent a frame that breaks the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefectExit {
    CoreStopped,
    EnginePanicked,
    BadParentFrame,
}

impl DefectExit {
    /// The exit code of a child that ends at this defect when `body` says
    /// whether a body of a run began in it: the code of the defect after a body
    /// began, and [`ChildExitCode::DefectBeforeAnyBody`] before. Pure.
    pub fn exit_code_given(self, body: BodyInProcess) -> ChildExitCode {
        match (body, self) {
            (BodyInProcess::NoneBegan, _) => ChildExitCode::DefectBeforeAnyBody,
            (BodyInProcess::OneBegan, Self::CoreStopped) => ChildExitCode::CoreStopped,
            (BodyInProcess::OneBegan, Self::EnginePanicked) => ChildExitCode::EnginePanicked,
            (BodyInProcess::OneBegan, Self::BadParentFrame) => ChildExitCode::BadParentFrame,
        }
    }

    /// The exit code of this process when it ends at this defect now
    /// ([`Self::exit_code_given`] with [`body_in_process`]).
    pub fn exit_code_here(self) -> i32 {
        self.exit_code_given(body_in_process()).code()
    }
}
