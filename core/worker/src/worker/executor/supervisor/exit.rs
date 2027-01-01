//! How a child process ended, and what its exit code means in the protocol.

use std::fmt;

use crate::worker::executor::protocol::{
    ChildExitCode, ProcessId, CORE_STOPPED_EXIT_CODE, DEFECT_BEFORE_ANY_BODY_EXIT_CODE,
    PARENT_GONE_EXIT_CODE,
};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::lifecycle::ExitFacts;

/// What the text of a reaped exit adds after the code of a child whose
/// run lease ended ([`ChildExitCode::RunLeaseEnded`]). The crash end of
/// each run of that child carries it.
pub(crate) const RUN_LEASE_ENDED_TEXT: &str = "the run lease ended";

/// The exit of a child that the spawner thread reaped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReapedExit {
    /// The child called `exit` with this code.
    ExitedWith(i32),
    /// A signal ended the child.
    KilledBySignal(i32),
}

impl ReapedExit {
    /// Read a `waitpid` status. `None`: the status is neither an exit nor a
    /// signal end (a stop or a continue, which the spawner never asks for).
    pub(super) fn from_wait_status(status: libc::c_int) -> Option<Self> {
        match (libc::WIFEXITED(status), libc::WIFSIGNALED(status)) {
            (true, _) => Some(Self::ExitedWith(libc::WEXITSTATUS(status))),
            (false, true) => Some(Self::KilledBySignal(libc::WTERMSIG(status))),
            (false, false) => None,
        }
    }

    /// What this end means in the protocol.
    pub fn meaning(self) -> ExitMeaning {
        match self {
            Self::ExitedWith(0) => ExitMeaning::Clean,
            Self::ExitedWith(code) => match ChildExitCode::from_code(code) {
                Some(known) => ExitMeaning::Protocol(known),
                None => ExitMeaning::OtherCode(code),
            },
            Self::KilledBySignal(signal) => ExitMeaning::Signal(signal),
        }
    }

    /// Whether this is the end of a `SIGKILL`.
    pub fn is_sigkill(self) -> bool {
        matches!(self, Self::KilledBySignal(libc::SIGKILL))
    }
}

impl fmt::Display for ReapedExit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExitedWith(code) => match self.meaning() {
                ExitMeaning::Protocol(ChildExitCode::RunLeaseEnded) => {
                    write!(f, "exit code {code} ({RUN_LEASE_ENDED_TEXT})")
                }
                ExitMeaning::Clean
                | ExitMeaning::Protocol(_)
                | ExitMeaning::OtherCode(_)
                | ExitMeaning::Signal(_) => write!(f, "exit code {code}"),
            },
            Self::KilledBySignal(signal) => match signal_name(*signal) {
                Some(name) => write!(f, "signal {signal} ({name})"),
                None => write!(f, "signal {signal}"),
            },
        }
    }
}

/// The meaning of a reaped exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExitMeaning {
    /// Exit code 0: the child stopped after a stop frame.
    Clean,
    /// A code of the protocol ([`ChildExitCode`]).
    Protocol(ChildExitCode),
    /// A code outside the protocol: task code or a library called `exit`.
    OtherCode(i32),
    /// A signal ended the child.
    Signal(i32),
}

/// What the parent knows about the end of a child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildExit {
    /// The spawner thread reaped the child.
    Reaped(ReapedExit),
    /// The child ended, but another waiter in this process took its exit
    /// status, so the code is not known ([`ExitState::ReapedElsewhere`]).
    ReapedElsewhere,
    /// No exit was seen within the wait after a `SIGKILL`.
    ExitUnknown,
}

impl ChildExit {
    /// Maps this observed child exit into persisted [`ExitFacts`]: a
    /// signal is kind 1, [`CORE_STOPPED_EXIT_CODE`] kind 2, every other exit
    /// code (the engine panic code
    /// [`crate::worker::executor::protocol::ENGINE_PANICKED_EXIT_CODE`]
    /// included) kind 3 with its code, an exit that was not seen kind 5.
    pub fn to_exit_facts(self) -> ExitFacts {
        match self {
            Self::Reaped(ReapedExit::KilledBySignal(sig)) => ExitFacts {
                kind: ChildProcessExitKind::OsSignal,
                value: Some(sig),
            },
            Self::Reaped(ReapedExit::ExitedWith(CORE_STOPPED_EXIT_CODE)) => ExitFacts {
                kind: ChildProcessExitKind::CoreStopped,
                value: Some(CORE_STOPPED_EXIT_CODE),
            },
            Self::Reaped(ReapedExit::ExitedWith(code)) => ExitFacts {
                kind: ChildProcessExitKind::ExitCode,
                value: Some(code),
            },
            Self::ReapedElsewhere | Self::ExitUnknown => ExitFacts {
                kind: ChildProcessExitKind::NotSeen,
                value: None,
            },
        }
    }

    /// True when the child exited with [`PARENT_GONE_EXIT_CODE`] (`71`), which
    /// is a protocol/OS defect if observed by a still-live parent.
    pub fn is_live_parent_gone_defect(self) -> bool {
        matches!(
            self,
            Self::Reaped(ReapedExit::ExitedWith(PARENT_GONE_EXIT_CODE))
        )
    }

    /// What this exit of a child that ended by itself while it held occupants
    /// says of the cause. Pure.
    pub fn loss_reading(self) -> LossReading {
        let reaped = match self {
            Self::Reaped(reaped) => reaped,
            Self::ReapedElsewhere | Self::ExitUnknown => return LossReading::Unexplained,
        };
        match reaped.meaning() {
            ExitMeaning::Protocol(ChildExitCode::RunLeaseEnded) => LossReading::SeatLeaseExpired,
            ExitMeaning::Protocol(ChildExitCode::DefectBeforeAnyBody) => {
                LossReading::DefectBeforeAnyBody
            }
            ExitMeaning::Protocol(ChildExitCode::MemoryLimit) => LossReading::MemoryLimitPassed,
            // A defect exit after a body began: the body can have caused it, so
            // it is read as any other death, and blames a lone run of a fresh child.
            ExitMeaning::Protocol(
                ChildExitCode::CoreStopped
                | ChildExitCode::EnginePanicked
                | ChildExitCode::BadParentFrame
                | ChildExitCode::ParentGone
                | ChildExitCode::BadArguments
                | ChildExitCode::StoppedWithExecutorThreads
                | ChildExitCode::BootFailed
                | ChildExitCode::ReparentFailed
                | ChildExitCode::ProtocolMismatch
                | ChildExitCode::SeatLost
                | ChildExitCode::ChildHookFailed,
            )
            | ExitMeaning::Clean
            | ExitMeaning::OtherCode(_)
            | ExitMeaning::Signal(_) => LossReading::Unexplained,
        }
    }
}

/// The cause of the loss of a child that ended by itself while it held
/// occupants, as its exit names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LossReading {
    /// Exit code [`ChildExitCode::RunLeaseEnded`]: the seat occupant lease of
    /// the child expired.
    SeatLeaseExpired,
    /// Exit code [`ChildExitCode::DefectBeforeAnyBody`]: a defect of Perennial
    /// ended the child before any body of a run began in it. No occupant
    /// caused it.
    DefectBeforeAnyBody,
    /// Exit code [`ChildExitCode::MemoryLimit`]: the child went above its
    /// memory limit and ended itself.
    MemoryLimitPassed,
    /// A signal, an exit code outside the protocol, a code of the protocol that
    /// names no cause outside the occupants (a lost seat, a parent gone while it
    /// lives, a defect of Perennial after a body began: its core stopped, the
    /// engine of a wake-up panicked, or a frame of the parent broke the
    /// protocol), or an exit that was not seen.
    Unexplained,
}

impl fmt::Display for ChildExit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reaped(exit) => exit.fmt(f),
            Self::ReapedElsewhere => f.write_str("the exit status was taken by another waiter"),
            Self::ExitUnknown => f.write_str("no exit seen after SIGKILL"),
        }
    }
}

/// How a child that held no task ended by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndWithoutTask {
    /// Exit code [`ChildExitCode::CoreStopped`], or
    /// [`ChildExitCode::DefectBeforeAnyBody`] for a child in which no body
    /// began: a defect of Perennial ended the child after it reported any
    /// start it refused. The slot logs it at error level and boots a new child.
    CoreStopped,
    /// Exit code [`ChildExitCode::MemoryLimit`]: the child went above its
    /// memory limit and ended itself. The slot replaces it as a memory
    /// recycle.
    MemoryLimit,
    /// Any other end. The slot replaces the child with no log of its own.
    Other,
}

impl EndWithoutTask {
    /// The reading of `exit`. Pure.
    pub fn of(exit: ChildExit) -> Self {
        let reaped = match exit {
            ChildExit::Reaped(reaped) => reaped,
            ChildExit::ReapedElsewhere | ChildExit::ExitUnknown => return Self::Other,
        };
        match reaped.meaning() {
            ExitMeaning::Protocol(
                ChildExitCode::CoreStopped | ChildExitCode::DefectBeforeAnyBody,
            ) => Self::CoreStopped,
            ExitMeaning::Protocol(ChildExitCode::MemoryLimit) => Self::MemoryLimit,
            ExitMeaning::Protocol(
                ChildExitCode::ParentGone
                | ChildExitCode::BadParentFrame
                | ChildExitCode::BadArguments
                | ChildExitCode::StoppedWithExecutorThreads
                | ChildExitCode::BootFailed
                | ChildExitCode::ReparentFailed
                | ChildExitCode::ProtocolMismatch
                | ChildExitCode::RunLeaseEnded
                | ChildExitCode::EnginePanicked
                | ChildExitCode::SeatLost
                | ChildExitCode::ChildHookFailed,
            )
            | ExitMeaning::Clean
            | ExitMeaning::OtherCode(_)
            | ExitMeaning::Signal(_) => Self::Other,
        }
    }
}

/// Log a child that ended with [`ChildExitCode::CoreStopped`] while it held
/// no task: error level, with the cause. The slot then boots a new child.
pub fn log_core_stopped_child(pid: ProcessId) {
    tracing::error!(
        pid = pid.get(),
        "child {} ended itself at a defect of Perennial, with exit code {CORE_STOPPED_EXIT_CODE} \
         or {DEFECT_BEFORE_ANY_BODY_EXIT_CODE} before any body began in it: its core stopped (a \
         panic in a core background task of the child, or a fork after its core started; the \
         last log line of the child names the cause). It held no task; a new child replaces it",
        pid.get(),
    );
}

/// The process state of a spawned child, as the spawner thread publishes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitState {
    /// The process has not been reaped.
    Running,
    /// The spawner thread reaped the process.
    Reaped(ReapedExit),
    /// Another waiter in this process took the exit status (`waitpid`
    /// answered `ECHILD`). The exit is not known. Only a defect elsewhere in
    /// the process leads here: the spawner thread is the one owner of child
    /// reaping.
    ReapedElsewhere,
}

impl ExitState {
    /// The exit of the child as it is known now: `ExitUnknown` for a process that
    /// was not reaped yet. Pure.
    pub fn exit_seen(self) -> ChildExit {
        match self {
            Self::Running => ChildExit::ExitUnknown,
            Self::Reaped(reaped) => ChildExit::Reaped(reaped),
            Self::ReapedElsewhere => ChildExit::ReapedElsewhere,
        }
    }
}

/// The names of the signals a child most often ends with.
fn signal_name(signal: i32) -> Option<&'static str> {
    match signal {
        libc::SIGHUP => Some("SIGHUP"),
        libc::SIGINT => Some("SIGINT"),
        libc::SIGILL => Some("SIGILL"),
        libc::SIGABRT => Some("SIGABRT"),
        libc::SIGFPE => Some("SIGFPE"),
        libc::SIGKILL => Some("SIGKILL"),
        libc::SIGBUS => Some("SIGBUS"),
        libc::SIGSEGV => Some("SIGSEGV"),
        libc::SIGPIPE => Some("SIGPIPE"),
        libc::SIGTERM => Some("SIGTERM"),
        _ => None,
    }
}
