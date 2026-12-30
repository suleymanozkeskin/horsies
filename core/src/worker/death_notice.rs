//! The notice to a worker that was declared dead.
//!
//! The reaper that declares a worker dead owes one notice on the channel of that
//! worker, `perennial_worker_<worker_id>`. A worker that still runs then sends a
//! beat at once. The beat finds the row of the worker dead, and the watchdog
//! kills the children and ends the process. So the notice stops nothing by
//! itself: a notice that is lost, or that no declaration sent, costs one beat.
//!
//! A reconnect of the listener asks for a beat too: the notice can have been sent
//! while the listener was down.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::task::JoinHandle;

use crate::worker::runner_beats::BeatNow;
use perennial_core_db::db::{PayloadFilter, WakeEvent, WakeSubscription};
use perennial_core_store::broker::process_listener::{
    fixed_channel, ChannelSubscriptionRefused, ProcessListener,
};

/// The start of the notice channel of a worker; its worker id follows it. The
/// statement of the declaration writes the same name.
const WORKER_CHANNEL_PREFIX: &str = "perennial_worker_";

/// The payload of the notice to a worker that was declared dead.
const DECLARED_DEAD_PAYLOAD: &str = "declared_dead";

/// Subscribes, on `listener`, to the notice that the worker `worker_id` was
/// declared dead.
///
/// Errors: [`ChannelSubscriptionRefused`] of the channel.
pub(crate) async fn subscribe_death_notice(
    listener: &ProcessListener,
    worker_id: i32,
) -> Result<WakeSubscription, ChannelSubscriptionRefused> {
    let channel = fixed_channel(&format!("{WORKER_CHANNEL_PREFIX}{worker_id}"));
    let payload = PayloadFilter::Payload(DECLARED_DEAD_PAYLOAD.to_owned());
    listener
        .subscribe_wake(channel.clone(), payload)
        .await
        .map_err(|cause| ChannelSubscriptionRefused { channel, cause })
}

/// The task that asks for a beat at each death notice. A drop ends it.
pub(crate) struct BeatAtDeathNotice {
    task: JoinHandle<()>,
}

impl BeatAtDeathNotice {
    /// Starts the task on the runtime of the caller. It ends when the listener
    /// stops: the worker then learns of its death at its next beat.
    pub(crate) fn start(notice: WakeSubscription, beat_now: BeatNow) -> Self {
        let task = tokio::spawn(async move {
            loop {
                match notice.recv().await {
                    WakeEvent::Notified | WakeEvent::Gap => beat_now.ask(),
                    WakeEvent::Stopped => return,
                }
            }
        });
        Self { task }
    }
}

impl Drop for BeatAtDeathNotice {
    fn drop(&mut self) {
        self.task.abort();
    }
}
