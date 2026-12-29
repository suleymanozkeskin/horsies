//! A test probe in the settle task of a wake-up: it holds the task after
//! the end of the wake-up was settled and before the worker forgets its
//! run. In that window the database has ended the wake-up (the child's
//! commit, the release at a child exit), and the worker still holds the
//! run, while its claim loop goes on.
//!
//! A test arms one hold for a workflow name ([`arm`]); the next settled
//! wake-up of a run of that workflow waits at the probe until the test
//! releases it. A workflow that no test armed never waits, so tests that
//! run in parallel in this process do not meet each other's holds. Test
//! builds only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use uuid::Uuid;

/// The armed holds, by workflow name.
static ARMED: Mutex<Option<HashMap<String, ArmedHold>>> = Mutex::new(None);

/// One armed hold as the probe takes it.
struct ArmedHold {
    reached: oneshot::Sender<Uuid>,
    release: oneshot::Receiver<()>,
}

/// The test side of one armed hold.
pub(super) struct ForgetHold {
    reached: oneshot::Receiver<Uuid>,
    release: oneshot::Sender<()>,
}

fn armed() -> MutexGuard<'static, Option<HashMap<String, ArmedHold>>> {
    // A poisoned lock means a panic while it was held; the map is valid.
    ARMED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Arms one hold for the next settled wake-up of a run of `workflow_name`.
///
/// # Panics
///
/// When a hold of that name is armed already: each test arms its own
/// workflow name once.
pub(super) fn arm(workflow_name: &str) -> ForgetHold {
    let (reached_sender, reached) = oneshot::channel();
    let (release, release_receiver) = oneshot::channel();
    let earlier = armed().get_or_insert_with(HashMap::new).insert(
        workflow_name.to_owned(),
        ArmedHold {
            reached: reached_sender,
            release: release_receiver,
        },
    );
    assert!(
        earlier.is_none(),
        "a forget hold of {workflow_name} was armed twice"
    );
    ForgetHold { reached, release }
}

impl ForgetHold {
    /// The run whose settle task waits at the probe, once one does within
    /// `bound`.
    ///
    /// # Panics
    ///
    /// When no settle task reached the probe within `bound`.
    pub(super) async fn reached(&mut self, bound: Duration) -> Uuid {
        match tokio::time::timeout(bound, &mut self.reached).await {
            Ok(Ok(run)) => run,
            Ok(Err(_dropped)) => panic!("the armed forget hold was dropped unreached"),
            Err(_elapsed) => panic!("no settled wake-up reached the forget hold within {bound:?}"),
        }
    }

    /// Lets the held settle task forget its run.
    pub(super) fn release(self) {
        // A settle task that is gone (its worker stopped) needs no release.
        let _gone: Result<(), ()> = self.release.send(());
    }
}

/// The probe: the settle task of a wake-up of `run` of `workflow_name`
/// waits here while a test holds it.
pub(super) async fn before_forget(workflow_name: &str, run: Uuid) {
    let taken = armed()
        .as_mut()
        .and_then(|holds| holds.remove(workflow_name));
    let Some(ArmedHold { reached, release }) = taken else {
        return;
    };
    // A test that stopped waiting for the probe needs no notice.
    let _not_awaited: Result<(), Uuid> = reached.send(run);
    // A dropped release lets the task go on.
    let _released: Result<(), oneshot::error::RecvError> = release.await;
}
