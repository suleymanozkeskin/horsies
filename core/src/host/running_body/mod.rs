//! The scope of a running body, without the process that runs it.
//!
//! - [`LatchWatcher`]: what the run tells when its body returned.

mod latch_watcher;

pub(crate) use latch_watcher::LatchWatcher;
