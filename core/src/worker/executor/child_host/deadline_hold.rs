//! A hold for tests, at the point where the deadline task of a shared thread
//! run has won the gate and has not queued `deadline_fired` yet. A test
//! installs the hold of a run by its task id, waits for `reached`, does what
//! the case needs, and lets the task go on with `release`.

use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Notify;
use uuid::Uuid;

/// The two ends of one hold.
pub(super) struct DeadlineHold {
    /// Notified when the deadline task reached the hold.
    pub(super) reached: Notify,
    /// Notified by the test to let the deadline task go on.
    pub(super) release: Notify,
}

static HOLDS: Mutex<Vec<(Uuid, Arc<DeadlineHold>)>> = Mutex::new(Vec::new());

/// Hold the deadline task of the run of `task_id`.
pub(super) fn install(task_id: Uuid) -> Arc<DeadlineHold> {
    let hold = Arc::new(DeadlineHold {
        reached: Notify::new(),
        release: Notify::new(),
    });
    HOLDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((task_id, Arc::clone(&hold)));
    hold
}

/// Wait at the hold of the run of `task_id`, when a test installed one.
pub(super) async fn pause(task_id: Uuid) {
    let hold = HOLDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(held, _hold)| *held == task_id)
        .map(|(_held, hold)| Arc::clone(hold));
    if let Some(hold) = hold {
        hold.reached.notify_one();
        hold.release.notified().await;
    }
}
