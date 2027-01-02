//! The arguments of child mode: `<binary> --perennial-child <fd> <worker pid>`.
//! The supervisor appends the descriptor number of the child's socket and
//! the worker's pid, as for the Python child program. A program that cannot
//! come to its child host tells it to the worker with them
//! ([`ChildArgs::report_boot_failure`], or [`report_boot_failure_on`] for a
//! host that has only the number).

use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::os::fd::RawFd;

use crate::worker::executor::protocol::{
    encode_child_frame, BootDetail, BootErrorName, BootFailedFrame, ChildFrame, ProcessId,
    ReportedBootCause,
};
use perennial_core_model::process_exit::EXIT_DRAIN_BOUND;

/// The first argument that starts the app program again in child mode.
pub const CHILD_MODE_ARGUMENT: &str = "--perennial-child";

/// The arguments of a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildArgs {
    pub(super) socket_fd: RawFd,
    pub(super) worker_pid: ProcessId,
}

impl ChildArgs {
    /// The descriptor number of the child's socket, as the supervisor
    /// passed it. `run_child_host` closes the socket when it returns. A host
    /// whose process ends later keeps a duplicate open until its end, so the
    /// parent reads the exit and not an end of the socket before it. Pure.
    pub fn socket_fd(&self) -> RawFd {
        self.socket_fd
    }

    /// Tell the worker why this child cannot serve, on the socket of these
    /// arguments: [`report_boot_failure_on`].
    ///
    /// Errors: those of [`report_boot_failure_on`].
    pub fn report_boot_failure(
        &self,
        cause: ReportedBootCause,
        error_name: &str,
        detail: &str,
    ) -> io::Result<()> {
        report_boot_failure_on(self.socket_fd, cause, error_name, detail)
    }
}

/// Tell the worker why this child cannot serve: one `boot_failed` frame on
/// the socket `socket_fd`, in the place of the ready frame. The worker names
/// `cause`, `error_name` and `detail` in its log and in its refusal, and
/// kills the process group of the child. The two texts are cut at their
/// bounds.
///
/// Only for a program that ends before
/// [`run_child_host`](super::run_child_host): the child host takes the socket
/// and reports its own failures, and a second writer breaks its frames.
///
/// The frame goes out with plain system calls on the number: no new
/// descriptor is made, because the failure can be that the process has none
/// left, and no value that owns a descriptor is made of a number that this
/// code does not own. A number with no open descriptor is an error, not
/// undefined behaviour. A number of another open socket of the process gets
/// the frame: the number must be the one that the supervisor passed.
///
/// Effects: the frame on the socket, which stays open, and the send timeout
/// of the socket set to [`EXIT_DRAIN_BOUND`]. A socket that takes no byte for
/// that bound ends the write, so a worker that reads nothing does not hold
/// the end of the process. Each write call has the bound, and the frame
/// needs at most one call per part.
///
/// Errors: the `io::Error` of the system call. `EBADF`: no open descriptor
/// has the number. `ENOTSOCK`: the descriptor is no socket. `WouldBlock`: the
/// socket took no byte for the bound. Another error: the worker is gone or
/// the write failed. The worker then has no frame, or a part of one, which
/// it drops.
pub fn report_boot_failure_on(
    socket_fd: RawFd,
    cause: ReportedBootCause,
    error_name: &str,
    detail: &str,
) -> io::Result<()> {
    let frame = ChildFrame::BootFailed(BootFailedFrame {
        cause,
        error_name: BootErrorName::cut(error_name),
        detail: BootDetail::cut(detail),
    });
    let encoded = encode_child_frame(&frame).expect("a boot_failed frame with cut texts encodes");
    bound_each_write(socket_fd)?;
    encoded.write_to(SocketNumber(socket_fd))
}

/// Set the send timeout of the socket `socket_fd` to [`EXIT_DRAIN_BOUND`]
/// (`SO_SNDTIMEO`): a write that takes no byte for that time fails with
/// `EAGAIN`. The bound is not zero, which would mean no timeout.
///
/// Errors: the `io::Error` of `setsockopt`.
fn bound_each_write(socket_fd: RawFd) -> io::Result<()> {
    let timeout = libc::timeval {
        tv_sec: libc::time_t::try_from(EXIT_DRAIN_BOUND.as_secs())
            .expect("the seconds of EXIT_DRAIN_BOUND fit a time_t"),
        // Below 1_000_000, so the value fits the `suseconds_t` of every
        // platform (`i32` on macOS, `i64` on Linux).
        tv_usec: EXIT_DRAIN_BOUND.subsec_micros() as libc::suseconds_t,
    };
    let length = libc::socklen_t::try_from(std::mem::size_of::<libc::timeval>())
        .expect("the size of a timeval fits a socklen_t");
    // SAFETY: setsockopt reads `length` bytes of the live local `timeout`.
    // The descriptor is an integer argument: a number with no open
    // descriptor gives EBADF.
    let result = unsafe {
        libc::setsockopt(
            socket_fd,
            libc::SOL_SOCKET,
            libc::SO_SNDTIMEO,
            std::ptr::from_ref(&timeout).cast::<libc::c_void>(),
            length,
        )
    };
    match result {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

/// The descriptor number of the child's socket as a sink of `write` calls.
/// It owns nothing and closes nothing.
struct SocketNumber(RawFd);

impl Write for SocketNumber {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // SAFETY: write reads at most `bytes.len()` bytes of the live slice
        // `bytes`. The descriptor is an integer argument: a number with no
        // open descriptor gives EBADF.
        let written =
            unsafe { libc::write(self.0, bytes.as_ptr().cast::<libc::c_void>(), bytes.len()) };
        usize::try_from(written).map_err(|_| io::Error::last_os_error())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Why child-mode arguments cannot be used. The child exits with the
/// bad-arguments code.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChildArgsError {
    #[error("child mode needs the socket descriptor and the worker pid")]
    Missing,
    #[error("the socket descriptor '{found}' is not a descriptor number")]
    SocketNotADescriptor { found: String },
    #[error("the worker pid '{found}' is not a pid")]
    WorkerPidNotAPid { found: String },
    #[error("child mode takes two arguments after {CHILD_MODE_ARGUMENT}; '{found}' is one more")]
    ExtraArgument { found: String },
}

/// How a worker binary was started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildMode {
    /// Not in child mode: the binary runs as the worker or another command.
    Worker,
    /// Child mode: serve as a Rust child.
    Child(ChildArgs),
    /// Child mode with arguments that cannot be used.
    BadArguments(ChildArgsError),
}

fn text(argument: &OsStr) -> String {
    argument.to_string_lossy().into_owned()
}

/// Read the process arguments, the program name first.
pub fn child_mode<I: IntoIterator<Item = OsString>>(arguments: I) -> ChildMode {
    let mut arguments = arguments.into_iter().skip(1);
    match arguments.next() {
        Some(first) if first.as_os_str() == OsStr::new(CHILD_MODE_ARGUMENT) => {
            match parse_child_args(arguments) {
                Ok(args) => ChildMode::Child(args),
                Err(error) => ChildMode::BadArguments(error),
            }
        }
        Some(_) | None => ChildMode::Worker,
    }
}

fn parse_child_args(
    mut arguments: impl Iterator<Item = OsString>,
) -> Result<ChildArgs, ChildArgsError> {
    let (Some(fd), Some(pid)) = (arguments.next(), arguments.next()) else {
        return Err(ChildArgsError::Missing);
    };
    if let Some(extra) = arguments.next() {
        return Err(ChildArgsError::ExtraArgument {
            found: text(&extra),
        });
    }
    let socket_fd = fd
        .to_str()
        .and_then(|fd| fd.parse::<RawFd>().ok())
        .filter(|fd| *fd >= 0)
        .ok_or_else(|| ChildArgsError::SocketNotADescriptor { found: text(&fd) })?;
    let worker_pid = pid
        .to_str()
        .and_then(|pid| pid.parse::<u32>().ok())
        .and_then(ProcessId::new)
        .ok_or_else(|| ChildArgsError::WorkerPidNotAPid { found: text(&pid) })?;
    Ok(ChildArgs {
        socket_fd,
        worker_pid,
    })
}

#[cfg(test)]
mod tests {
    use std::io::{ErrorKind, Read};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::worker::executor::protocol::{encode_child_frame, MAX_BOOT_DETAIL_CHARS};

    /// The child whose end of the socket to the worker is `socket`.
    fn child_of(socket: &UnixStream) -> ChildArgs {
        ChildArgs {
            socket_fd: socket.as_raw_fd(),
            worker_pid: ProcessId::new(4242).expect("4242 is a pid"),
        }
    }

    fn report(child: ChildArgs, detail: &str) -> io::Result<()> {
        child.report_boot_failure(ReportedBootCause::AppLoadFailed, "ProgramEnded", detail)
    }

    /// The bytes of the frame that [`report`] sends for a `detail` inside its
    /// bound.
    fn frame_bytes(detail: &str) -> Vec<u8> {
        encode_child_frame(&ChildFrame::BootFailed(BootFailedFrame {
            cause: ReportedBootCause::AppLoadFailed,
            error_name: BootErrorName::new("ProgramEnded".to_owned()).expect("a short name"),
            detail: BootDetail::new(detail.to_owned()).expect("a detail inside its bound"),
        }))
        .expect("the frame encodes")
        .to_bytes()
    }

    #[test]
    fn a_boot_failure_reaches_the_worker_cut_at_its_bound_and_the_socket_stays_open() {
        let (socket, mut worker) = UnixStream::pair().expect("a pair of sockets");
        let long = "x".repeat(MAX_BOOT_DETAIL_CHARS + 1);
        report(child_of(&socket), "planned").expect("the first frame is written");
        report(child_of(&socket), &long).expect("the socket is still open");
        drop(socket);
        let mut read = Vec::new();
        let _count = worker.read_to_end(&mut read).expect("the worker reads");
        let cut = &long[..MAX_BOOT_DETAIL_CHARS];
        assert_eq!(read, [frame_bytes("planned"), frame_bytes(cut)].concat());
    }

    #[test]
    fn a_boot_failure_for_a_worker_that_is_gone_is_an_error() {
        let (socket, worker) = UnixStream::pair().expect("a pair of sockets");
        drop(worker);
        assert!(report(child_of(&socket), "planned").is_err());
    }

    /// Each failure of the system calls names its errno: no value that owns
    /// a descriptor is made of the number.
    #[test]
    fn a_number_with_no_descriptor_and_a_descriptor_that_is_no_socket_are_named() {
        let (pipe_read, _pipe_write) = std::io::pipe().expect("a pipe");
        let cases = [
            (RawFd::MAX, libc::EBADF),
            (-1, libc::EBADF),
            (pipe_read.as_raw_fd(), libc::ENOTSOCK),
        ];
        for (socket_fd, errno) in cases {
            let child = ChildArgs {
                socket_fd,
                worker_pid: ProcessId::new(4242).expect("4242 is a pid"),
            };
            let refused = report(child, "planned").expect_err("no socket to write to");
            assert_eq!(refused.raw_os_error(), Some(errno), "{socket_fd}");
        }
    }

    /// The last writes of one byte fill what a write of the block leaves free.
    #[test]
    fn a_worker_that_reads_nothing_does_not_hold_the_report_of_a_boot_failure() {
        let (socket, _worker) = UnixStream::pair().expect("a pair of sockets");
        socket
            .set_nonblocking(true)
            .expect("a socket that does not wait");
        for block in [vec![0_u8; 1024], vec![0_u8]] {
            while (&socket).write(&block).is_ok_and(|taken| taken > 0) {}
        }
        socket.set_nonblocking(false).expect("a socket that waits");
        let started = Instant::now();
        let refused = report(child_of(&socket), "planned").expect_err("the socket is full");
        let waited = started.elapsed();
        assert_eq!(refused.kind(), ErrorKind::WouldBlock);
        assert!(
            waited < EXIT_DRAIN_BOUND + Duration::from_secs(5),
            "{waited:?}"
        );
    }
}
