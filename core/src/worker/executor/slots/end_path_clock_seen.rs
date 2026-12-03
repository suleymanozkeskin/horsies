//! An observation for tests, at the point where `run_one` of an isolated
//! run has moved its run clock to the end-path state (it read the latch
//! frame). A test installs the observation of a run by its task id and waits
//! for it; the wait ends when the run clock moved, however late that is.

use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Notify;
use uuid::Uuid;

static SEEN: Mutex<Vec<(Uuid, Arc<Notify>)>> = Mutex::new(Vec::new());

/// Observe the run clock of the run of `task_id`.
pub(super) fn install(task_id: Uuid) -> Arc<Notify> {
    let seen = Arc::new(Notify::new());
    SEEN.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((task_id, Arc::clone(&seen)));
    seen
}

/// The run clock of the run of `task_id` moved to the end-path state. The
/// signal is kept when no test waits yet.
pub(super) fn note(task_id: Uuid) {
    let seen = SEEN
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(observed, _seen)| *observed == task_id)
        .map(|(_observed, seen)| Arc::clone(seen));
    if let Some(seen) = seen {
        seen.notify_one();
    }
}
