//! The OOM score of the worker's children (Linux).
//!
//! Every child that the spawner starts with `exec` writes
//! [`CHILD_OOM_SCORE_ADJ`] to its own `/proc/self/oom_score_adj` in the
//! forked process, before `exec`, so before its program runs any code. The
//! task children of every client, the preload process and the handler child
//! start this way. A child forked from the preload process inherits the
//! value of the preload process. The worker keeps its own value: a process
//! may raise its own value without a privilege, but a value below its floor
//! needs `CAP_SYS_RESOURCE`, and the worker does not try to lower its own.
//!
//! - A failed raise does not stop the child. The child runs with the value
//!   that it inherited from the worker ([`ChildOomScore`]).
//! - The forked child writes how its raise ended to a socket pair, as one record
//!   of at most [`RECORD_CAPACITY`] bytes. The spawner reads the record after
//!   the spawn, and [`OomScoreRaises`] logs the first child of the worker
//!   whose raise failed or was not reported, once.

use std::ffi::CStr;
use std::fmt;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};

use super::{above_standard_streams, prepare_child};

/// The `oom_score_adj` that every child of the worker gives itself. To pick
/// the process that an out-of-memory kill ends, the kernel adds
/// `oom_score_adj / 1000` of the memory that it can use (the memory limit of
/// the cgroup, or the memory of the host) to the memory of each process.
/// 1000, the maximum, puts every child above every process at 0, such as
/// the worker, whatever their sizes. Among the children, the one that uses
/// the most memory still goes first.
pub(super) const CHILD_OOM_SCORE_ADJ: i16 = 1000;

/// The highest `oom_score_adj` of the worker that still lets the kernel
/// prefer a child. A child at [`CHILD_OOM_SCORE_ADJ`] outranks the worker
/// by `(1000 - worker value) / 1000` of the memory that the kernel counts.
/// At 500, the worker must use more than half of that memory to outrank an
/// empty child. Above it, the margin is under half: a worker that holds
/// results or a large heap can be the first victim. Kubernetes gives a
/// `Burstable` pod a value that nears 1000, and a `BestEffort` pod 1000.
/// `Guaranteed` pods get -997, and a plain container or unit gets 0.
pub(super) const WORKER_OOM_SCORE_ADJ_WEAKENS_CHILDREN_ABOVE: i16 = 500;

/// The file of a process's own OOM score adjustment.
const OOM_SCORE_ADJ_PATH: &CStr = c"/proc/self/oom_score_adj";

/// The first byte of a record: how the raise ended.
const RECORD_RAISED: u8 = b'R';
const RECORD_OPEN_FAILED: u8 = b'O';
const RECORD_WRITE_FAILED: u8 = b'W';
const RECORD_WRITE_INCOMPLETE: u8 = b'I';
/// The bytes of an errno in a record, in the byte order of the host.
const ERRNO_BYTES: usize = std::mem::size_of::<i32>();
/// The longest record: the tag, then the errno of the call that failed.
const RECORD_CAPACITY: usize = 1 + ERRNO_BYTES;
/// One byte more than a record, so a read shows a longer write.
const READ_CAPACITY: usize = RECORD_CAPACITY + 1;
/// A read of the report socket that a signal interrupts is tried this often.
const READ_ATTEMPTS: u32 = 3;

/// How a child's raise of its own OOM score ended, in the forked child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChildOomScore {
    /// The child set its `oom_score_adj` to [`CHILD_OOM_SCORE_ADJ`].
    Raised,
    /// `open` of `/proc/self/oom_score_adj` failed with this errno (for
    /// example: no `/proc`, a read-only `/proc`, a process that is not
    /// dumpable). The child keeps the value of the worker.
    OpenFailed { errno: i32 },
    /// `write` failed with this errno. The child keeps the value of the
    /// worker.
    WriteFailed { errno: i32 },
    /// `write` took only part of the value. The kernel takes all of it or
    /// none, so the value that the child holds is not known.
    WriteIncomplete,
}

impl fmt::Display for ChildOomScore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = OOM_SCORE_ADJ_PATH.to_string_lossy();
        match self {
            Self::Raised => write!(formatter, "the child wrote {CHILD_OOM_SCORE_ADJ} to {path}"),
            Self::OpenFailed { errno } => write!(
                formatter,
                "the open of {path} failed: {}",
                io::Error::from_raw_os_error(*errno),
            ),
            Self::WriteFailed { errno } => write!(
                formatter,
                "the write to {path} failed: {}",
                io::Error::from_raw_os_error(*errno),
            ),
            Self::WriteIncomplete => {
                write!(formatter, "the write to {path} took only part of the value")
            }
        }
    }
}

/// Why the spawner has no record of a child's raise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReportLoss {
    /// The report socket held no record: the forked child wrote none.
    Empty,
    /// The report socket held `length` bytes that form no record.
    NotARecord { length: usize },
    /// The read of the report socket failed with this errno.
    ReadFailed { errno: i32 },
}

impl fmt::Display for ReportLoss {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("the report socket held no record"),
            Self::NotARecord { length } => {
                write!(
                    formatter,
                    "the report socket held {length} bytes that form no record"
                )
            }
            Self::ReadFailed { errno } => write!(
                formatter,
                "the read of the report socket failed: {}",
                io::Error::from_raw_os_error(*errno),
            ),
        }
    }
}

/// Whether the spawner logged a child whose raise failed or was not
/// reported. Only the first such child of a worker is logged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureLog {
    NoneLogged,
    FirstLogged,
}

/// The raises of the OOM scores of one spawner's children: one per worker.
#[derive(Debug)]
pub(super) struct OomScoreRaises {
    failures: FailureLog,
}

impl Default for OomScoreRaises {
    fn default() -> Self {
        Self {
            failures: FailureLog::NoneLogged,
        }
    }
}

impl OomScoreRaises {
    /// Start `process`. In the forked child, before `exec`: raise its OOM
    /// score, then [`prepare_child`]. After the spawn: read how the raise
    /// ended, and log it when it is the first failure of this spawner.
    ///
    /// Errors: the report socket could not open, or the spawn failed. A
    /// failed raise is no error: the child runs.
    pub fn start(
        &mut self,
        process: &mut Command,
        child_fd: RawFd,
        parent_pid: libc::pid_t,
    ) -> io::Result<Child> {
        let report = ReportSocket::open()?;
        let raise = RaiseInChild {
            report: report.write.as_raw_fd(),
            text: CHILD_OOM_SCORE_ADJ.to_string().into_bytes(),
        };
        // SAFETY: the hook runs in the forked child before `exec` and calls
        // only async-signal-safe functions (open, write, close, setsid,
        // fcntl, prctl, getppid, _exit). It reads `raise` and allocates
        // nothing.
        unsafe {
            process.pre_exec(move || {
                raise.run();
                prepare_child(child_fd, parent_pid)
            });
        }
        let started = process.spawn()?;
        self.note(started.id(), report.read());
        Ok(started)
    }

    /// Log the first child whose raise failed or was not reported.
    fn note(&mut self, pid: u32, raise: Result<ChildOomScore, ReportLoss>) {
        match (raise, self.failures) {
            (Ok(ChildOomScore::Raised), _) | (_, FailureLog::FirstLogged) => {}
            (Ok(not_raised), FailureLog::NoneLogged) => {
                tracing::warn!(
                    pid,
                    "Child pid={pid} did not raise its oom_score_adj to {CHILD_OOM_SCORE_ADJ}: \
                     {not_raised}. It runs with the value of the worker, so in an \
                     out-of-memory kill the kernel does not prefer it over the worker. Only \
                     the first such child of this worker is logged"
                );
                self.failures = FailureLog::FirstLogged;
            }
            (Err(loss), FailureLog::NoneLogged) => {
                tracing::warn!(
                    pid,
                    "Child pid={pid} gave no report of its oom_score_adj raise: {loss}. Whether \
                     it runs with {CHILD_OOM_SCORE_ADJ} is not known. Only the first such child \
                     of this worker is logged"
                );
                self.failures = FailureLog::FirstLogged;
            }
        }
    }
}

/// The socket pair on which one forked child reports its raise. Both ends
/// are close-on-exec (`UnixStream::pair` makes them so in the same call on
/// Linux): the child's copies close at its `exec`. The read end is
/// non-blocking, so the read after the spawn never waits, also when another
/// thread forked a process that holds a copy of the write end. The write end
/// is numbered above the standard streams, so the stdio of the child does not
/// take its place before the hook writes to it; the read end is used only in
/// the worker.
struct ReportSocket {
    read: UnixStream,
    write: UnixStream,
}

impl ReportSocket {
    /// Errors: the `io::Error` of `socketpair`, of the non-blocking mode, or
    /// of the duplicate of the write end (for example `EMFILE`). No
    /// descriptor of the call stays open then.
    fn open() -> io::Result<Self> {
        let (read, write) = UnixStream::pair()?;
        read.set_nonblocking(true)?;
        Ok(Self {
            read,
            write: above_standard_streams(write)?,
        })
    }

    /// The record of the child, after the spawn returned: the child has
    /// run its hook, so its record is in the socket or it wrote none.
    fn read(self) -> Result<ChildOomScore, ReportLoss> {
        drop(self.write);
        let mut buffer = [0_u8; READ_CAPACITY];
        for _ in 0..READ_ATTEMPTS {
            match (&self.read).read(&mut buffer) {
                Ok(count) => return decode(&buffer[..count]),
                Err(error) =>
                {
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "io::ErrorKind is non-exhaustive; every other error is a failed read"
                    )]
                    match error.kind() {
                        io::ErrorKind::Interrupted => continue,
                        io::ErrorKind::WouldBlock => return Err(ReportLoss::Empty),
                        _ => {
                            return Err(ReportLoss::ReadFailed {
                                errno: error
                                    .raw_os_error()
                                    .expect("a failed read of a socket names its errno"),
                            })
                        }
                    }
                }
            }
        }
        Err(ReportLoss::ReadFailed { errno: libc::EINTR })
    }
}

/// What the forked child needs for its raise: the write end of the report
/// socket and the text of [`CHILD_OOM_SCORE_ADJ`], made before the fork.
struct RaiseInChild {
    report: RawFd,
    text: Vec<u8>,
}

impl RaiseInChild {
    /// Raise the OOM score of this process and write how it ended to the
    /// report socket. Async-signal-safe. A failed write of the record leaves
    /// the socket empty, which the spawner reads as [`ReportLoss::Empty`].
    fn run(&self) {
        let record = encode(raise_own_score(OOM_SCORE_ADJ_PATH, &self.text));
        let bytes = record.bytes();
        // SAFETY: a write of a live local buffer to the open write end of the
        // report socket, which is numbered above the standard streams.
        let _written = unsafe {
            libc::write(
                self.report,
                bytes.as_ptr().cast::<libc::c_void>(),
                bytes.len(),
            )
        };
    }
}

/// Write `text` to `path`, the `oom_score_adj` file of this process.
/// Async-signal-safe: open, write and close.
fn raise_own_score(path: &CStr, text: &[u8]) -> ChildOomScore {
    // SAFETY: open of a NUL-terminated path with integer flags.
    let file = match unsafe { libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC) } {
        -1 => {
            return ChildOomScore::OpenFailed {
                errno: last_errno(),
            }
        }
        file => file,
    };
    // SAFETY: a write of the live slice `text` to the descriptor opened
    // above.
    let written = unsafe { libc::write(file, text.as_ptr().cast::<libc::c_void>(), text.len()) };
    let write_errno = last_errno();
    // SAFETY: close of the descriptor opened above. Its result changes
    // nothing: the kernel took the value at the write.
    let _closed = unsafe { libc::close(file) };
    match usize::try_from(written) {
        Ok(count) if count == text.len() => ChildOomScore::Raised,
        Ok(_) => ChildOomScore::WriteIncomplete,
        Err(_) => ChildOomScore::WriteFailed { errno: write_errno },
    }
}

/// The errno of the last failed call of this thread.
fn last_errno() -> i32 {
    // SAFETY: __errno_location returns the address of this thread's errno.
    unsafe { *libc::__errno_location() }
}

/// One record in a buffer of [`RECORD_CAPACITY`] bytes.
struct Record {
    buffer: [u8; RECORD_CAPACITY],
    length: usize,
}

impl Record {
    fn tag(tag: u8) -> Self {
        let mut buffer = [0_u8; RECORD_CAPACITY];
        buffer[0] = tag;
        Self { buffer, length: 1 }
    }

    fn tag_and_errno(tag: u8, errno: i32) -> Self {
        let mut buffer = [0_u8; RECORD_CAPACITY];
        buffer[0] = tag;
        buffer[1..].copy_from_slice(&errno.to_ne_bytes());
        Self {
            buffer,
            length: RECORD_CAPACITY,
        }
    }

    fn bytes(&self) -> &[u8] {
        &self.buffer[..self.length]
    }
}

/// The record of `score`. Pure; allocates nothing.
fn encode(score: ChildOomScore) -> Record {
    match score {
        ChildOomScore::Raised => Record::tag(RECORD_RAISED),
        ChildOomScore::OpenFailed { errno } => Record::tag_and_errno(RECORD_OPEN_FAILED, errno),
        ChildOomScore::WriteFailed { errno } => Record::tag_and_errno(RECORD_WRITE_FAILED, errno),
        ChildOomScore::WriteIncomplete => Record::tag(RECORD_WRITE_INCOMPLETE),
    }
}

/// The score that the bytes of one read hold. Pure.
fn decode(bytes: &[u8]) -> Result<ChildOomScore, ReportLoss> {
    let not_a_record = ReportLoss::NotARecord {
        length: bytes.len(),
    };
    let errno = |tail: &[u8]| {
        <[u8; ERRNO_BYTES]>::try_from(tail)
            .map(i32::from_ne_bytes)
            .map_err(|_| not_a_record)
    };
    match bytes {
        [] => Err(ReportLoss::Empty),
        [RECORD_RAISED] => Ok(ChildOomScore::Raised),
        [RECORD_WRITE_INCOMPLETE] => Ok(ChildOomScore::WriteIncomplete),
        [RECORD_OPEN_FAILED, tail @ ..] => {
            errno(tail).map(|errno| ChildOomScore::OpenFailed { errno })
        }
        [RECORD_WRITE_FAILED, tail @ ..] => {
            errno(tail).map(|errno| ChildOomScore::WriteFailed { errno })
        }
        _ => Err(not_a_record),
    }
}

/// What the worker's own `oom_score_adj` means for the kernel's preference
/// of children.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WorkerScoreVerdict {
    /// The value is at or below the limit: the kernel prefers the children.
    ChildrenPreferred { adj: i16 },
    /// The value is above the limit: the preference of the children is
    /// weak or absent.
    ChildrenWeakened { adj: i16 },
    /// The value could not be read: whether the children are preferred is
    /// not known.
    NotRead { cause: String },
}

/// The verdict for the value that `read` holds. Pure.
pub(super) fn judge_worker_score(read: Result<i16, String>) -> WorkerScoreVerdict {
    match read {
        Ok(adj) if adj > WORKER_OOM_SCORE_ADJ_WEAKENS_CHILDREN_ABOVE => {
            WorkerScoreVerdict::ChildrenWeakened { adj }
        }
        Ok(adj) => WorkerScoreVerdict::ChildrenPreferred { adj },
        Err(cause) => WorkerScoreVerdict::NotRead { cause },
    }
}

/// The `oom_score_adj` of this process, read from `path`.
fn read_worker_score(path: &str) -> Result<i16, String> {
    let text = std::fs::read_to_string(path).map_err(|error| format!("read {path}: {error}"))?;
    text.trim()
        .parse::<i16>()
        .map_err(|error| format!("parse {path}: {error}"))
}

/// Log one WARN line when the worker's own `oom_score_adj` weakens the
/// preference for its children, or cannot be read. Logs nothing otherwise.
/// Reads one file; changes nothing.
pub(super) fn warn_when_worker_score_weakens_children() {
    let path = OOM_SCORE_ADJ_PATH.to_string_lossy();
    match judge_worker_score(read_worker_score(&path)) {
        WorkerScoreVerdict::ChildrenPreferred { .. } => {}
        WorkerScoreVerdict::ChildrenWeakened { adj } => tracing::warn!(
            adj,
            "The worker has oom_score_adj {adj}, above \
             {WORKER_OOM_SCORE_ADJ_WEAKENS_CHILDREN_ABOVE}. Its children run with \
             {CHILD_OOM_SCORE_ADJ}, so the kernel prefers a child over the worker only while \
             the worker uses less than {margin_permille} per mille of the memory limit more \
             than that child. Out-of-memory containment of the children is weak or off. In \
             Kubernetes, set requests.memory equal to limits.memory (Guaranteed QoS)",
            margin_permille = i32::from(CHILD_OOM_SCORE_ADJ) - i32::from(adj),
        ),
        WorkerScoreVerdict::NotRead { cause } => tracing::warn!(
            "The worker could not read its own oom_score_adj ({cause}). Whether the kernel \
             prefers its children in an out-of-memory kill is not known"
        ),
    }
}

/// The process whose OOM score a test reads.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy)]
pub(super) enum ScoreHolder {
    /// The test process: the worker of the test's spawner.
    ThisProcess,
    Child(crate::worker::executor::protocol::ProcessId),
}

/// The `oom_score_adj` that the kernel holds for `holder` now, from
/// `/proc`. Panics when the file cannot be read or parsed.
#[cfg(any(test, feature = "test-support"))]
pub(super) fn held_oom_score_adj(holder: ScoreHolder) -> i16 {
    let path = match holder {
        ScoreHolder::ThisProcess => OOM_SCORE_ADJ_PATH.to_string_lossy().into_owned(),
        ScoreHolder::Child(pid) => format!("/proc/{}/oom_score_adj", pid.get()),
    };
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {path}: {error}"))
        .trim()
        .parse()
        .unwrap_or_else(|error| panic!("parse {path}: {error}"))
}

#[cfg(test)]
mod tests;
