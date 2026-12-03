//! An observation for tests, at the point where `run_one` of an isolated
//! run has moved its run clock to the end-path state (it read the latch
//! frame). A test installs the observation of a run by its task id and waits
//! for it; the wait ends when the run clock moved, however late that is. The
//! entry leaves the registry when the test drops its guard.

use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Notify;
use uuid::Uuid;

static SEEN: Mutex<Vec<(Uuid, Arc<Notify>)>> = Mutex::new(Vec::new());

/// The observation of one run. Dropping it removes the entry.
pub(super) struct ClockSeen {
    task_id: Uuid,
    seen: Arc<Notify>,
}

impl ClockSeen {
    /// Complete when the run clock of the run moved to the end-path state;
    /// at once when it moved before the call.
    pub(super) async fn moved(&self) {
        self.seen.notified().await;
    }
}

impl Drop for ClockSeen {
    fn drop(&mut self) {
        SEEN.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(observed, _seen)| *observed != self.task_id);
    }
}

/// Observe the run clock of the run of `task_id`.
pub(super) fn install(task_id: Uuid) -> ClockSeen {
    let seen = Arc::new(Notify::new());
    SEEN.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((task_id, Arc::clone(&seen)));
    ClockSeen { task_id, seen }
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
