//! A hold for tests, at the point where the deadline task of a shared thread
//! run has won the gate and has not queued `deadline_fired` yet. A test
//! installs the hold of a run by its task id, waits for `reached`, does what
//! the case needs, and lets the task go on with `release`. The hold is a
//! guard: when it drops, the task goes on and the hold is removed, so a test
//! that fails never leaves the task parked.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use uuid::Uuid;

/// How long a test waits for the deadline task to reach its hold.
const HOLD_REACHED_BOUND: Duration = Duration::from_secs(30);

/// The two ends of one hold.
struct DeadlineHold {
    /// Notified when the deadline task reached the hold.
    reached: Notify,
    /// Notified by the test to let the deadline task go on.
    release: Notify,
}

/// The hold of the deadline task of one run. Dropping it lets the task go on
/// and removes the hold.
pub(super) struct HeldDeadline {
    task_id: Uuid,
    hold: Arc<DeadlineHold>,
}

impl HeldDeadline {
    /// Wait until the deadline task is at the hold. Panics with the task id
    /// when it does not come within [`HOLD_REACHED_BOUND`]: the run did not
    /// reach its deadline.
    pub(super) async fn reached(&self) {
        let waited = tokio::time::timeout(HOLD_REACHED_BOUND, self.hold.reached.notified()).await;
        assert!(
            waited.is_ok(),
            "the deadline task of run {} did not reach its hold within {HOLD_REACHED_BOUND:?}",
            self.task_id
        );
    }

    /// Let the deadline task go on.
    pub(super) fn release(&self) {
        self.hold.release.notify_one();
    }
}

impl Drop for HeldDeadline {
    fn drop(&mut self) {
        self.hold.release.notify_one();
        HOLDS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(held, _hold)| *held != self.task_id);
    }
}

static HOLDS: Mutex<Vec<(Uuid, Arc<DeadlineHold>)>> = Mutex::new(Vec::new());

/// Hold the deadline task of the run of `task_id`.
pub(super) fn install(task_id: Uuid) -> HeldDeadline {
    let hold = Arc::new(DeadlineHold {
        reached: Notify::new(),
        release: Notify::new(),
    });
    HOLDS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((task_id, Arc::clone(&hold)));
    HeldDeadline { task_id, hold }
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
