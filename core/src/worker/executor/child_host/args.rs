//! The arguments of child mode: `<binary> --perennial-child <fd> <worker pid>`.
//! The supervisor appends the descriptor number of the child's socket and
//! the worker's pid, as for the Python child program. A program that cannot
//! come to its child host tells it to the worker with them
//! ([`ChildArgs::report_boot_failure`]).

use std::ffi::{OsStr, OsString};
use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::net::UnixStream;

use super::link::write_frame;
use crate::worker::executor::protocol::{
    BootDetail, BootErrorName, BootFailedFrame, ChildFrame, ProcessId, ReportedBootCause,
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

    /// Tell the worker why this child cannot serve: one `boot_failed` frame,
    /// in the place of the ready frame. The worker names `cause`,
    /// `error_name` and `detail` in its log and in its refusal, and kills the
    /// process group of the child. The two texts are cut at their bounds.
    ///
    /// Only for a program that ends before
    /// [`run_child_host`](super::run_child_host): the child host takes the
    /// socket and reports its own failures, and a second writer breaks its
    /// frames.
    ///
    /// Effects: the frame on the socket, which stays open. A socket that
    /// takes no byte for [`EXIT_DRAIN_BOUND`] ends the write, so a worker that
    /// reads nothing does not hold the end of the process.
    ///
    /// Errors: the `io::Error` of the write. The worker is gone, it reads
    /// nothing, or the descriptor is no open socket. The worker then has no
    /// frame, or a part of one, which it drops.
    pub fn report_boot_failure(
        &self,
        cause: ReportedBootCause,
        error_name: &str,
        detail: &str,
    ) -> io::Result<()> {
        let frame = ChildFrame::BootFailed(BootFailedFrame {
            cause,
            error_name: BootErrorName::cut(error_name),
            detail: BootDetail::cut(detail),
        });
        // SAFETY: the supervisor passed this descriptor to this process as its
        // socket, and only the child host, which does not run, takes it over.
        // The stream is never dropped, so the descriptor stays open.
        let socket = ManuallyDrop::new(unsafe { UnixStream::from_raw_fd(self.socket_fd) });
        socket.set_write_timeout(Some(EXIT_DRAIN_BOUND))?;
        write_frame(&socket, &frame)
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
    use std::io::{ErrorKind, Read, Write};
    use std::os::fd::AsRawFd;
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
