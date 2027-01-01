//! Whether a body of a run began in this process.
//!
//! A child process that ends at a defect of Perennial names the defect by its
//! exit code. Before any body began in the child, no code of a run can have
//! caused the defect, so the child says so with its own exit code, and the
//! worker blames no run. After a body began, a body can have caused it (through
//! the socket of the child, native code, or a message of its seat), so the child
//! ends with the code of the defect, and the worker blames a lone run of a fresh
//! child as for any other death.

use std::sync::atomic::{AtomicBool, Ordering};

/// Set once, when the first body of a run begins in this process.
static A_BODY_BEGAN: AtomicBool = AtomicBool::new(false);

/// Whether a body of a run began in this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyInProcess {
    /// No body began: a defect now is one of Perennial alone.
    NoneBegan,
    /// A body began: a defect now can come from the code of a run.
    OneBegan,
}

/// Notes that a body of a run begins in this process. Called where the core
/// hands a run to its body, and where a client hands a run to a seat of its
/// own. Effects: one store; a later call changes nothing.
pub fn note_a_body_began() {
    A_BODY_BEGAN.store(true, Ordering::Release);
}

/// Whether a body of a run began in this process so far.
pub fn body_in_process() -> BodyInProcess {
    match A_BODY_BEGAN.load(Ordering::Acquire) {
        true => BodyInProcess::OneBegan,
        false => BodyInProcess::NoneBegan,
    }
}
