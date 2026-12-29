//! A test probe of the order between the end write of an attempt or a
//! wake-up and the notice of its freed seat.
//!
//! A test arms one hold for a name (a task name, or a workflow name for a
//! wake-up) on one settle path ([`arm`]). The next settle task of a run of
//! that name on that path waits after the end of the run came back and
//! before the worker writes the end, until the test releases it
//! ([`before_end_write`]); it binds the hold to its worker. From then on,
//! each wake of that worker's claim loop on a freed seat reports whether the
//! worker still keeps the held run ([`claim_loop_woke_on_a_freed_seat`]). A
//! name that no test armed never waits, so tests that run in parallel in this
//! process do not meet each other's holds. A hold waits at one point of the
//! settle task ([`HoldPoint`]): before the end write, or after it and before
//! the worker forgets the run. Test builds only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use super::child_exits::Dispatched;

/// The settle path of an attempt or a wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SettlePath {
    /// The settle task of a dispatched attempt (`serve::settle_attempt`).
    Attempt,
    /// The settle task of a fresh-process confirmation
    /// (`attempt_confirmations::settle_confirmation`).
    Confirmation,
    /// The settle task of a dispatched wake-up (`wake_ups::settle_wake_up`);
    /// the held run is the workflow run of the wake-up.
    WakeUp,
    /// The settle task of a fresh-process wake-up confirmation
    /// (`confirmations::settle_confirmation`); the held run is the workflow
    /// run of the confirmation.
    WakeUpConfirmation,
}

/// Where the settle task waits while a test holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HoldPoint {
    /// After the end came back, before the worker writes the end
    /// ([`before_end_write`]).
    BeforeEndWrite,
    /// After the end write returned, before the worker forgets the run
    /// ([`before_forget`]): the database holds the end, and the next attempt
    /// of a retrying run when the end owes one.
    BeforeForget,
}

/// What the claim loop found when it woke on a freed seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FreedSeatWake {
    /// The worker still keeps the held run: the seat's attempt or wake-up
    /// is not forgotten yet.
    HeldRunStillKept,
    /// The worker forgot the held run.
    HeldRunForgotten,
}

/// The wakes that one armed hold buffers for its test. Engine tuning: the
/// test reads each wake as it comes, and a test worker wakes on a freed seat
/// a few times; a full buffer fails the claim loop loud (a panic, which the
/// supervision reports as the death of the claim loop), so a larger buffer
/// changes no result of a test that passes.
const WAKES_BUFFERED: usize = 64;

/// The state of one armed hold.
enum HoldState {
    /// No settle task reached the hold yet.
    Waiting {
        reached: oneshot::Sender<Uuid>,
        release: oneshot::Receiver<()>,
    },
    /// The settle task of `run` (a task run, or the workflow run of a
    /// wake-up, by the hold's path) of the worker whose dispatched runs are
    /// at `worker` reached the hold.
    Bound { worker: usize, run: Uuid },
}

/// One armed hold.
struct ArmedHold {
    task_name: String,
    path: SettlePath,
    point: HoldPoint,
    state: HoldState,
    wakes: mpsc::Sender<FreedSeatWake>,
}

/// The armed holds. Bounded by the tests that run at once in this process.
static ARMED: Mutex<Vec<ArmedHold>> = Mutex::new(Vec::new());

fn armed() -> MutexGuard<'static, Vec<ArmedHold>> {
    // A poisoned lock means a panic while it was held; the list is valid.
    ARMED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The identity of a worker in this process: the address of its
/// dispatched attempts.
fn worker_of(dispatched: &Arc<Dispatched>) -> usize {
    Arc::as_ptr(dispatched) as usize
}

/// The test side of one armed hold. Its drop disarms the hold.
pub(super) struct SeatNotifyHold {
    task_name: String,
    path: SettlePath,
    point: HoldPoint,
    reached: Option<oneshot::Receiver<Uuid>>,
    release: Option<oneshot::Sender<()>>,
    wakes: mpsc::Receiver<FreedSeatWake>,
}

/// Arms one hold before the end write for the next settle task of a run of
/// `task_name` on `path` ([`arm_at`] with [`HoldPoint::BeforeEndWrite`]).
pub(super) fn arm(task_name: &str, path: SettlePath) -> SeatNotifyHold {
    arm_at(task_name, path, HoldPoint::BeforeEndWrite)
}

/// Arms one hold at `point` for the next settle task of a run of `task_name`
/// on `path`.
///
/// # Panics
///
/// When a hold of that name, path and point is armed already: each test arms
/// its own once.
pub(super) fn arm_at(task_name: &str, path: SettlePath, point: HoldPoint) -> SeatNotifyHold {
    let (reached_sender, reached) = oneshot::channel();
    let (release, release_receiver) = oneshot::channel();
    let (wakes_sender, wakes) = mpsc::channel(WAKES_BUFFERED);
    let mut holds = armed();
    assert!(
        !holds
            .iter()
            .any(|hold| hold.task_name == task_name && hold.path == path && hold.point == point),
        "a seat notify hold of {task_name} on {path:?} at {point:?} was armed twice"
    );
    holds.push(ArmedHold {
        task_name: task_name.to_owned(),
        path,
        point,
        state: HoldState::Waiting {
            reached: reached_sender,
            release: release_receiver,
        },
        wakes: wakes_sender,
    });
    SeatNotifyHold {
        task_name: task_name.to_owned(),
        path,
        point,
        reached: Some(reached),
        release: Some(release),
        wakes,
    }
}

impl SeatNotifyHold {
    /// The task run whose settle task waits at the hold, once one does
    /// within `bound`.
    ///
    /// # Panics
    ///
    /// When no settle task reached the hold within `bound`, or this hold was
    /// asked twice.
    pub(super) async fn reached(&mut self, bound: Duration) -> Uuid {
        let reached = self
            .reached
            .take()
            .expect("the hold is asked for its task run once");
        match tokio::time::timeout(bound, reached).await {
            Ok(Ok(task_run)) => task_run,
            Ok(Err(_dropped)) => panic!("the armed seat notify hold was dropped unreached"),
            Err(_elapsed) => panic!("no settle task reached the seat notify hold within {bound:?}"),
        }
    }

    /// The wakes of the claim loop on a freed seat within `window`.
    pub(super) async fn wakes_within(&mut self, window: Duration) -> Vec<FreedSeatWake> {
        let mut seen = Vec::new();
        let ended = tokio::time::sleep(window);
        tokio::pin!(ended);
        loop {
            tokio::select! {
                () = &mut ended => return seen,
                wake = self.wakes.recv() => match wake {
                    Some(wake) => seen.push(wake),
                    None => return seen,
                },
            }
        }
    }

    /// The next wake of the claim loop on a freed seat, once one comes
    /// within `bound`.
    ///
    /// # Panics
    ///
    /// When no wake came within `bound`.
    pub(super) async fn next_wake(&mut self, bound: Duration) -> FreedSeatWake {
        match tokio::time::timeout(bound, self.wakes.recv()).await {
            Ok(Some(wake)) => wake,
            Ok(None) => panic!("the seat notify hold was disarmed"),
            Err(_elapsed) => panic!("the claim loop did not wake on a freed seat within {bound:?}"),
        }
    }

    /// Lets the held settle task write the end.
    pub(super) fn release(&mut self) {
        if let Some(release) = self.release.take() {
            // A settle task that is gone (its worker stopped) needs no release.
            let _gone: Result<(), ()> = release.send(());
        }
    }
}

impl Drop for SeatNotifyHold {
    fn drop(&mut self) {
        armed().retain(|hold| {
            !(hold.task_name == self.task_name
                && hold.path == self.path
                && hold.point == self.point)
        });
    }
}

/// The probe of a settle task: the settle task of `task_run` of
/// `task_name` on `path`, of the worker of `dispatched`, waits here while a
/// test holds it. Called after the end came back and before the end write.
pub(super) async fn before_end_write(
    path: SettlePath,
    task_name: &str,
    task_run: Uuid,
    dispatched: &Arc<Dispatched>,
) {
    wait_at(
        HoldPoint::BeforeEndWrite,
        path,
        task_name,
        task_run,
        dispatched,
    )
    .await;
}

/// The probe of a settle task after its end write returned: as
/// [`before_end_write`], called before the worker forgets the run.
pub(super) async fn before_forget(
    path: SettlePath,
    task_name: &str,
    task_run: Uuid,
    dispatched: &Arc<Dispatched>,
) {
    wait_at(
        HoldPoint::BeforeForget,
        path,
        task_name,
        task_run,
        dispatched,
    )
    .await;
}

/// Waits while a test holds the settle task of `task_run` at `point`.
async fn wait_at(
    point: HoldPoint,
    path: SettlePath,
    task_name: &str,
    task_run: Uuid,
    dispatched: &Arc<Dispatched>,
) {
    let taken = {
        let mut holds = armed();
        holds
            .iter_mut()
            .find(|hold| {
                hold.task_name == task_name
                    && hold.path == path
                    && hold.point == point
                    && matches!(hold.state, HoldState::Waiting { .. })
            })
            .map(|hold| {
                let bound = HoldState::Bound {
                    worker: worker_of(dispatched),
                    run: task_run,
                };
                std::mem::replace(&mut hold.state, bound)
            })
    };
    let Some(HoldState::Waiting { reached, release }) = taken else {
        return;
    };
    // A test that stopped waiting for the hold needs no notice.
    let _not_awaited: Result<(), Uuid> = reached.send(task_run);
    // A dropped release lets the task go on.
    let _released: Result<(), oneshot::error::RecvError> = release.await;
}

/// The probe of the claim loop of the worker of `dispatched`: it woke on a
/// freed seat. Each hold bound to that worker gets what the worker keeps of
/// its held attempt.
///
/// # Panics
///
/// When the wakes of a hold fill [`WAKES_BUFFERED`].
pub(super) fn claim_loop_woke_on_a_freed_seat(dispatched: &Arc<Dispatched>) {
    let worker = worker_of(dispatched);
    for hold in armed().iter() {
        let HoldState::Bound { worker: bound, run } = hold.state else {
            continue;
        };
        if bound != worker {
            continue;
        }
        let kept = match hold.path {
            SettlePath::Attempt | SettlePath::Confirmation => dispatched.attempts.keeps(run),
            SettlePath::WakeUp | SettlePath::WakeUpConfirmation => {
                dispatched.wake_ups.holds_run(run)
            }
        };
        let wake = match kept {
            true => FreedSeatWake::HeldRunStillKept,
            false => FreedSeatWake::HeldRunForgotten,
        };
        match hold.wakes.try_send(wake) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(_)) => panic!(
                "the claim loop woke on a freed seat more than {WAKES_BUFFERED} times while a \
                 test held the settle of run {run}"
            ),
        }
    }
}
