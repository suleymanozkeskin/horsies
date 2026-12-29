//! The receiver of the latch of a run.

use std::panic::RefUnwindSafe;

use crate::worker::executor::protocol::EndWork;

/// Receives the latch of a run: the moment at which its body returned before
/// any stop, and the end path begins.
///
/// It is [`RefUnwindSafe`] because the public cancel signal of a run holds it:
/// a caller can keep that signal across `catch_unwind`.
pub(crate) trait LatchWatcher: Send + Sync + RefUnwindSafe + 'static {
    /// The body of the run of task `task_id` returned. `work` is the end-path
    /// work of the run so far. The run calls this at most once, on the thread
    /// that latches, so an implementation does not wait. It gives no answer:
    /// the end path goes on whether or not the watcher could pass the word on.
    fn body_returned(&self, task_id: uuid::Uuid, work: EndWork);
}
