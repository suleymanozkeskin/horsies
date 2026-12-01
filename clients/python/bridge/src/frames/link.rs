//! The frame link of the Python child (`ChildFrameLink`): the core reads the
//! parent's frames on a native thread (`horsies_core::start_host_frame_link`),
//! records each claim lease at its receipt, counts the runs that the serve
//! loops hold, and runs the lease watch, none of it under the GIL. Python
//! takes the frames with `next_frame`, which waits with the GIL released.

use std::os::fd::{BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::time::Duration;

use horsies_core::{start_host_frame_link, HostFrameLink, HostLinkEnd, HostLinkItem};
use pyo3::exceptions::{PyEOFError, PyOSError, PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;

use super::parent::{parent_frame_object, parent_refusal_object};
use super::{refuse_by_fork_rule, FrameOverBoundRecord};

/// The reader of the channel from the worker parent, on a native thread of
/// the core, with the claim lease of the child.
#[pyclass(module = "horsies._core", name = "ChildFrameLink", frozen)]
pub struct ChildFrameLinkHandle {
    link: HostFrameLink,
}

#[pymethods]
impl ChildFrameLinkHandle {
    /// Start the link on a copy of the descriptor `fd` of the child's end of
    /// the channel. The link reads the channel from now on; the caller only
    /// writes to it.
    ///
    /// Raises `ValueError` for a negative `fd` (`socket.fileno()` of a closed
    /// socket is -1), and `OSError` when the descriptor cannot be copied or
    /// the OS refuses the thread.
    #[new]
    fn new(fd: i32) -> PyResult<Self> {
        refuse_by_fork_rule()?;
        if fd < 0 {
            return Err(PyValueError::new_err(format!(
                "fd must be an open descriptor number, at least 0, got {fd}"
            )));
        }
        // SAFETY: `fd` is at least 0, as `borrow_raw` requires, and open for
        // the length of this call: the caller holds the socket it came from.
        // It is only borrowed to copy it; a number that is not open fails
        // the copy with `EBADF`.
        let borrowed = unsafe { BorrowedFd::borrow_raw(fd) };
        let owned: OwnedFd = borrowed
            .try_clone_to_owned()
            .map_err(|error| PyOSError::new_err(format!("cannot copy descriptor {fd}: {error}")))?;
        let link = start_host_frame_link(UnixStream::from(owned)).map_err(|error| {
            PyOSError::new_err(format!("cannot start the frame link thread: {error}"))
        })?;
        Ok(Self { link })
    }

    /// The next parent frame, in the order of the channel: `InitFrame`,
    /// `RunFrame`, `SharedRunFrame`, `CancelRunFrame`, `ClaimLeaseFrame`
    /// (only before the init frame and in the handler child), `EventsFrame`,
    /// `StopFrame`; `FrameOverBound`, `FrameRefused` or
    /// `ParentProtocolMismatch` when the next frame is refused. Waits with
    /// the GIL released: with no bound for `None`, else at most `timeout_s`
    /// seconds.
    ///
    /// Raises `EOFError` at the end of the channel and after the link ended,
    /// `TimeoutError` when no frame came within `timeout_s`, `OSError` when a
    /// read failed, and `ValueError` for a `timeout_s` that is negative or
    /// not finite.
    #[pyo3(signature = (timeout_s))]
    fn next_frame(&self, py: Python<'_>, timeout_s: Option<f64>) -> PyResult<Py<PyAny>> {
        let item = match timeout_s {
            None => py.detach(|| self.link.next_item()),
            Some(seconds) => {
                let bound = Duration::try_from_secs_f64(seconds).map_err(|_| {
                    PyValueError::new_err(format!(
                        "timeout_s must be a finite number of seconds, at least 0, got {seconds}"
                    ))
                })?;
                py.detach(|| self.link.next_item_within(bound))
                    .map_err(|late| PyTimeoutError::new_err(late.to_string()))?
            }
        };
        match item {
            HostLinkItem::Frame(frame) => parent_frame_object(py, *frame),
            HostLinkItem::OverBound(over) => FrameOverBoundRecord::from(over).into_py_any(py),
            HostLinkItem::Refused(refusal) => parent_refusal_object(py, &refusal),
            HostLinkItem::Ended(HostLinkEnd::Eof) => {
                Err(PyEOFError::new_err("the worker parent closed the channel"))
            }
            HostLinkItem::Ended(HostLinkEnd::AfterEnd) => Err(PyEOFError::new_err(
                "the frame link ended before: no frame follows",
            )),
            HostLinkItem::Ended(HostLinkEnd::ReadFailed) => Err(PyOSError::new_err(
                "a read of the channel from the worker parent failed",
            )),
        }
    }

    /// A serve loop took a run: it counts for the claim lease until
    /// `end_run`.
    fn begin_run(&self) {
        self.link.begin_run();
    }

    /// The run of an earlier `begin_run` ended.
    ///
    /// Raises `RuntimeError` when no run is held: a defect of the serve loop.
    fn end_run(&self) -> PyResult<()> {
        self.link
            .end_run()
            .map_err(|refused| PyRuntimeError::new_err(refused.to_string()))
    }

    /// The runs that the serve loops hold now.
    fn runs_held(&self) -> usize {
        self.link.runs_held()
    }

    /// Start the lease watch on a native thread: it ends the process with
    /// `CLAIM_LEASE_ENDED_EXIT_CODE` once the lease ended while a run is
    /// held, after it wrote the cause to the standard error (at most 100 ms;
    /// a line that blocks is left). The exit runs no exit handler and flushes
    /// no Python buffer. Call it once, before the ready frame.
    ///
    /// Raises `OSError` when the OS refuses the thread.
    fn start_lease_watch(&self) -> PyResult<()> {
        self.link.start_lease_watch().map_err(|error| {
            PyOSError::new_err(format!(
                "cannot start the claim lease watch thread: {error}"
            ))
        })
    }
}
