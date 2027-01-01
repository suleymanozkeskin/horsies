//! The report of a child whose program ended before its child host started.
//!
//! The child host tells the worker of every failure of its own boot steps.
//! The program of the worker runs before the host, and it can throw (a module
//! that changed under a running worker, no free descriptor) or end. The
//! package then calls [`report_boot_failure`]: the worker names the cause in
//! its log and in its refusal, and a shortage of a system resource counts as a
//! cause that can clear. Without the report the worker knows only that the
//! child ended before it was ready.

use std::sync::atomic::{AtomicBool, Ordering};

use napi_derive::napi;
use perennial_core::frame_protocol::{
    DefectExit, ReportedBootCause, ShortageErrno, BOOT_FAILED_EXIT_CODE,
};
use perennial_core::host::report_boot_failure_on;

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

/// The codes with which the package ends a child itself, by the table of the core.
#[napi(object, object_from_js = false)]
pub struct NativeChildExitCodes {
    /// A child that cannot serve: its boot failed.
    pub boot_failed: i32,
    /// A defect of Perennial beside the child host: whether a body of a run began in this child decides the code.
    pub host_defect: i32,
}

/// The codes of a child that ends now. Pure read.
#[napi(ts_return_type = "NativeEnvelope<NativeChildExitCodes>")]
pub fn child_exit_codes() -> Envelope<NativeChildExitCodes> {
    sync_call("child_exit_codes", || {
        Envelope::Value(NativeChildExitCodes {
            boot_failed: BOOT_FAILED_EXIT_CODE,
            host_defect: DefectExit::CoreStopped.exit_code_here(),
        })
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
/// socket `socket_fd`, in the place of the ready frame
/// ([`report_boot_failure_on`] of the core). `errno` is the code of the system
/// error, when the failure has one.
///
/// Call it only while [`child_host_started`] is false, and end the process
/// after it: the worker kills the process group of the child when it has the
/// frame. Effects: one frame on the socket, which stays open. A socket that
/// takes no byte for `EXIT_DRAIN_BOUND` of the core ends the write.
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
        let written =
            report_boot_failure_on(socket_fd, cause_of(errno.as_deref()), &error_name, &detail);
        let not_sent = match written {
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

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    use perennial_core::frame_protocol::{
        encode_child_frame, BootDetail, BootErrorName, BootFailedFrame, ChildFrame,
    };
    use perennial_core::process_exit::EXIT_DRAIN_BOUND;

    use super::*;

    /// What a test waits for more than the bound of the write.
    const WAIT_MARGIN: Duration = Duration::from_secs(5);

    /// The report of a program that ended with `Error: planned`, on `socket_fd`.
    fn report(socket_fd: i32) -> NativeBootFailureReport {
        let reported = report_boot_failure(
            socket_fd,
            None,
            "Error".to_owned(),
            "Error: planned".to_owned(),
        );
        match reported {
            Envelope::Value(report) => report,
            Envelope::Thrown(thrown) => panic!("the report threw: {thrown:?}"),
        }
    }

    #[test]
    fn the_frame_reaches_the_worker_and_the_socket_stays_open() {
        let (child, mut worker) = UnixStream::pair().expect("a pair of sockets");
        for _ in 0..2 {
            let report = report(child.as_raw_fd());
            assert_eq!(
                (report.exit_code, report.not_sent),
                (BOOT_FAILED_EXIT_CODE, None)
            );
        }
        drop(child);
        let mut read = Vec::new();
        let _count = worker.read_to_end(&mut read).expect("the worker reads");
        let one = encode_child_frame(&ChildFrame::BootFailed(BootFailedFrame {
            cause: ReportedBootCause::AppLoadFailed,
            error_name: BootErrorName::cut("Error"),
            detail: BootDetail::cut("Error: planned"),
        }))
        .expect("the frame encodes")
        .to_bytes();
        assert_eq!(read, [one.clone(), one].concat());
    }

    #[test]
    fn a_worker_that_is_gone_and_a_number_that_is_no_descriptor_are_not_sent() {
        let (child, worker) = UnixStream::pair().expect("a pair of sockets");
        drop(worker);
        for socket_fd in [child.as_raw_fd(), -1, i32::MAX] {
            let report = report(socket_fd);
            assert_eq!(report.exit_code, BOOT_FAILED_EXIT_CODE);
            assert!(report.not_sent.is_some(), "{socket_fd}");
        }
    }

    /// The process ends after the report: a worker that reads nothing must not
    /// hold that end. The last writes of one byte fill what a write of the
    /// block leaves free.
    #[test]
    fn a_worker_that_reads_nothing_does_not_hold_the_report() {
        let (child, _worker) = UnixStream::pair().expect("a pair of sockets");
        child
            .set_nonblocking(true)
            .expect("a socket that does not wait");
        for block in [vec![0_u8; 1024], vec![0_u8]] {
            while (&child).write(&block).is_ok_and(|taken| taken > 0) {}
        }
        child.set_nonblocking(false).expect("a socket that waits");
        let socket_fd = child.as_raw_fd();
        let (sender, ended) = std::sync::mpsc::channel();
        let _writer = std::thread::spawn(move || {
            let _sent = sender.send(report(socket_fd));
        });
        let report = ended
            .recv_timeout(EXIT_DRAIN_BOUND + WAIT_MARGIN)
            .expect("the report ends within the bound of its write");
        assert!(report.not_sent.is_some());
        drop(child);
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
