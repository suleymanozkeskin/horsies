//! The report of a child whose program ended before its child host started.
//!
//! The child host tells the worker of every failure of its own boot steps.
//! The program of the worker runs before the host, and it can throw (a module
//! that changed under a running worker, no free descriptor) or end. The
//! package then calls [`report_boot_failure`]: the worker names the cause in
//! its log and in its refusal, and a shortage of a system resource counts as a
//! cause that can clear. Without the report the worker knows only that the
//! child ended before it was ready.

use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};

use napi_derive::napi;
use perennial_core::frame_protocol::{
    encode_child_frame, BootDetail, BootErrorName, BootFailedFrame, ChildFrame, ReportedBootCause,
    ShortageErrno, BOOT_FAILED_EXIT_CODE,
};

use crate::call::guard::sync_call;
use crate::call::thrown::Envelope;

/// The child host of this process runs, or ran.
static HOST_STARTED: AtomicBool = AtomicBool::new(false);

/// The child host started on its thread: from now on it owns the socket to
/// the worker, and it ends the process.
pub(super) fn note_host_started() {
    HOST_STARTED.store(true, Ordering::Release);
}

/// Whether the child host of this process started. Pure read.
#[napi(ts_return_type = "NativeEnvelope<boolean>")]
pub fn child_host_started() -> Envelope<bool> {
    sync_call("child_host_started", || {
        Envelope::Value(HOST_STARTED.load(Ordering::Acquire))
    })
}

/// What became of the report of a failed boot.
#[napi(object, object_from_js = false)]
pub struct NativeBootFailureReport {
    /// The code that the process must end with.
    pub exit_code: i32,
    /// Why the worker gets no cause. Absent: the frame is written.
    pub not_sent: Option<String>,
}

/// Tell the worker why this child cannot serve: the `boot_failed` frame on the
/// socket `socket_fd`, in the place of the ready frame. `errno` is the code of
/// the system error, when the failure has one.
///
/// Call it only while [`child_host_started`] is false, and end the process
/// after it: the worker kills the process group of the child when it has the
/// frame. Effects: one frame on the socket, which stays open.
#[napi(ts_return_type = "NativeEnvelope<NativeBootFailureReport>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn report_boot_failure(
    socket_fd: i32,
    errno: Option<String>,
    error_name: String,
    detail: String,
) -> Envelope<NativeBootFailureReport> {
    sync_call("report_boot_failure", || {
        let frame = ChildFrame::BootFailed(BootFailedFrame {
            cause: cause_of(errno.as_deref()),
            error_name: BootErrorName::cut(&error_name),
            detail: BootDetail::cut(&detail),
        });
        let not_sent = match write_on_socket(socket_fd, &frame) {
            Ok(()) => None,
            Err(cause) => Some(cause.to_string()),
        };
        Envelope::Value(NativeBootFailureReport {
            exit_code: BOOT_FAILED_EXIT_CODE,
            not_sent,
        })
    })
}

/// The cause of a program that failed with the system error `errno`: a
/// shortage of a resource can clear, and every other failure comes again at
/// the next boot of the same program. Pure.
fn cause_of(errno: Option<&str>) -> ReportedBootCause {
    let shortage = ShortageErrno::ALL
        .into_iter()
        .find(|shortage| errno == Some(shortage.as_str()));
    match shortage {
        Some(shortage) => ReportedBootCause::ResourceShortage(shortage),
        None => ReportedBootCause::AppLoadFailed,
    }
}

/// Write `frame` on the socket `socket_fd`, which stays open. No new
/// descriptor is made: the failure can be that the process has none left.
///
/// Failure exits: the `io::Error` of the write, and of a number that is no
/// descriptor.
fn write_on_socket(socket_fd: RawFd, frame: &ChildFrame) -> io::Result<()> {
    if socket_fd < 0 {
        return Err(io::Error::from_raw_os_error(libc::EBADF));
    }
    let encoded =
        encode_child_frame(frame).map_err(|refused| io::Error::other(refused.to_string()))?;
    // SAFETY: the worker gave this process the descriptor of its socket, and
    // only the child host, which has not started, takes it over. The stream is
    // never dropped, so the descriptor stays open.
    let socket = ManuallyDrop::new(unsafe { UnixStream::from_raw_fd(socket_fd) });
    encoded.write_to(&*socket)
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::fd::AsRawFd;

    use super::*;

    fn failed(cause: ReportedBootCause) -> ChildFrame {
        ChildFrame::BootFailed(BootFailedFrame {
            cause,
            error_name: BootErrorName::cut("Error"),
            detail: BootDetail::cut("Error: planned"),
        })
    }

    #[test]
    fn the_frame_reaches_the_worker_and_the_socket_stays_open() {
        let (child, mut worker) = UnixStream::pair().expect("a pair of sockets");
        let frame = failed(ReportedBootCause::AppLoadFailed);
        write_on_socket(child.as_raw_fd(), &frame).expect("the first frame is written");
        write_on_socket(child.as_raw_fd(), &frame).expect("the socket is still open");
        drop(child);
        let mut read = Vec::new();
        let _count = worker.read_to_end(&mut read).expect("the worker reads");
        let one = encode_child_frame(&frame)
            .expect("the frame encodes")
            .to_bytes();
        assert_eq!(read, [one.clone(), one].concat());
    }

    #[test]
    fn a_worker_that_is_gone_and_a_number_that_is_no_descriptor_are_errors() {
        let (child, worker) = UnixStream::pair().expect("a pair of sockets");
        drop(worker);
        let frame = failed(ReportedBootCause::AppLoadFailed);
        assert!(write_on_socket(child.as_raw_fd(), &frame).is_err());
        assert!(write_on_socket(-1, &frame).is_err());
    }

    #[test]
    fn only_a_shortage_of_a_resource_can_clear() {
        assert_eq!(
            cause_of(Some("EMFILE")),
            ReportedBootCause::ResourceShortage(ShortageErrno::Emfile)
        );
        assert_eq!(
            cause_of(Some("ERR_MODULE_NOT_FOUND")),
            ReportedBootCause::AppLoadFailed
        );
        assert_eq!(cause_of(None), ReportedBootCause::AppLoadFailed);
    }
}
