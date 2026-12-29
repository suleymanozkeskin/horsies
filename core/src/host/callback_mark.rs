//! The mark of a host callback.
//!
//! The core may wait for a callback into the host (a value codec call). A
//! client call from inside that callback can wait for itself. The core marks
//! the calling thread around each host callback that it starts on a core
//! thread; a binding sets the same mark around a callback on the main thread
//! of its host. The client guards read the mark ([`in_host_callback`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cell::Cell;

thread_local! {
    /// Whether this thread runs a host callback that the core started.
    static IN_HOST_CALLBACK: Cell<bool> = const { Cell::new(false) };
}

/// Restores the mark that was set before the callback, also when the callback
/// panics.
struct RestoreMark {
    before: bool,
}

impl Drop for RestoreMark {
    fn drop(&mut self) {
        IN_HOST_CALLBACK.with(|mark| mark.set(self.before));
    }
}

/// Runs `callback` with the mark of a host callback set on this thread.
pub fn with_host_callback_mark<R>(callback: impl FnOnce() -> R) -> R {
    let before = IN_HOST_CALLBACK.with(|mark| mark.replace(true));
    let _restore = RestoreMark { before };
    callback()
}

/// Whether this thread runs a host callback that the core started.
pub fn in_host_callback() -> bool {
    IN_HOST_CALLBACK.with(Cell::get)
}
