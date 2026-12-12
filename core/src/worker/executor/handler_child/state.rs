//! The state of the handler child of a worker. Pure: no I/O.

use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::watch;

use crate::worker::executor::protocol::ProcessId;
use crate::worker::executor::supervisor::{BootFailureCause, LossCause};

/// The state of the handler child of a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandlerChildState {
    /// The worker runs no handler child: the app has no event handler and
    /// worker-ended spans are off.
    Off,
    /// A child boots: the first one, or one after a restart wait. The
    /// events wait in the event queue.
    Starting,
    /// A child sent its ready frame and takes events.
    Up { pid: ProcessId },
    /// No child runs. The events drop and count `child_down`.
    Down(HandlerChildDown),
}

/// Why no handler child runs, since when, and what follows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerChildDown {
    pub cause: HandlerDownCause,
    /// The detail of the cause: the text of the boot failure or of the loss.
    pub detail: String,
    pub since: DateTime<Utc>,
    pub next: AfterDown,
}

/// The cause of a handler child that is down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerDownCause {
    /// A boot ended before the ready frame.
    BootFailed(BootFailureCause),
    /// The start hook of the child failed or hung.
    StartHookFailed,
    /// A child that was up ended.
    Lost(LossCause),
}

impl std::fmt::Display for HandlerDownCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BootFailed(cause) => write!(f, "{cause}"),
            Self::StartHookFailed => f.write_str("the start hook of the child failed or hung"),
            Self::Lost(loss) => write!(f, "the child ended: {loss}"),
        }
    }
}

/// What follows a handler child that is down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterDown {
    /// A new child boots after this wait.
    BootsAgainAfter(Duration),
    /// A cause that repeats: no child boots until the worker restarts.
    StaysDown,
}

/// A read view of the state of the handler child, for the worker snapshot
/// and the wait for the first ready frame. Clones share one state.
#[derive(Debug, Clone)]
pub struct HandlerChildView(watch::Receiver<HandlerChildState>);

impl HandlerChildView {
    /// The view of a worker that runs no handler child: always
    /// [`HandlerChildState::Off`].
    pub fn off() -> Self {
        let (_unused, state) = watch::channel(HandlerChildState::Off);
        Self(state)
    }

    /// The view of the state that `state` publishes.
    pub(super) fn of(state: watch::Receiver<HandlerChildState>) -> Self {
        Self(state)
    }

    /// The state now.
    pub fn state(&self) -> HandlerChildState {
        self.0.borrow().clone()
    }

    /// Wait until the state is not [`HandlerChildState::Starting`], at most
    /// `bound`; give the state then. A supervision that ended leaves its
    /// last state.
    pub async fn settled(&self, bound: Duration) -> HandlerChildState {
        let mut state = self.0.clone();
        // A local, so the borrow of `state` that it holds ends before
        // `state` is dropped.
        let waited = tokio::time::timeout(
            bound,
            state.wait_for(|now| !matches!(now, HandlerChildState::Starting)),
        )
        .await;
        match waited {
            Ok(Ok(settled)) => settled.clone(),
            Ok(Err(_)) | Err(_) => self.state(),
        }
    }
}

fn boot_cause_name(cause: BootFailureCause) -> &'static str {
    match cause {
        BootFailureCause::AppLoadFailed => "app_load_failed",
        BootFailureCause::ChildPoolSetupFailed => "child_pool_setup_failed",
        BootFailureCause::TaskLoopCreateFailed => "task_loop_create_failed",
        BootFailureCause::SpawnFailed => "spawn_failed",
        BootFailureCause::LostBeforeReady { .. } => "lost_before_ready",
        BootFailureCause::NotReadyInTime => "not_ready_in_time",
        BootFailureCause::ProtocolMismatch(_) => "protocol_mismatch",
        BootFailureCause::ResourceShortage(_) => "resource_shortage",
        BootFailureCause::ThreadStartRefused => "thread_start_refused",
    }
}

fn loss_name(loss: LossCause) -> &'static str {
    match loss {
        LossCause::ChildDied => "child_died",
        LossCause::ChannelLost => "channel_lost",
        LossCause::ProtocolViolation => "protocol_violation",
        LossCause::ProtocolMismatch(_) => "protocol_mismatch",
        LossCause::KilledByParent => "killed_by_worker",
        LossCause::SlotDefect => "slot_defect",
        LossCause::SpawnerStopped => "spawner_stopped",
    }
}
