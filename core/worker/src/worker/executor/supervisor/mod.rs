//! The supervisor of child processes: start, watch, signal and reap them,
//! read their frames, and name how each one ended.
//!
//! - [`spawner`]: the spawner thread, the one owner of every spawn, kill
//!   and reap. It publishes each child's [`exit::ExitState`]. On Linux it
//!   also runs the preload process and forks children from it.
//! - [`socket`]: the socket pair of a child, with explicit buffer sizes.
//! - [`channel`]: the parent side of one child: the reader task, the frame
//!   writer, and the verdict rules after an exit, an EOF or a bad frame.
//! - [`reception`]: the count of complete frames and the partial frame of a
//!   channel, for the hold of a due backstop.
//! - [`exit`]: reaped exits and their meaning in the protocol.
//! - [`boot`]: boot failure causes and the restart rules of a slot.

pub mod boot;
pub mod channel;
pub mod exit;
mod exit_watch;
pub mod notice_route;
pub mod reception;
pub mod relay;
pub mod socket;
pub mod source;
pub mod spawner;

#[cfg(test)]
mod child_io_tests;
#[cfg(test)]
mod inbox_tests;
#[cfg(test)]
mod relay_load_tests;
#[cfg(test)]
mod relay_tests;
#[cfg(test)]
mod reply_line_tests;
#[cfg(test)]
mod tests;

pub use boot::{
    boot_end_of, slot_down_delay, BootCounts, BootDecision, BootEnd, BootFailure, BootFailureCause,
    BootReply, CauseKind, LastRecord, PoolAtFailure, CHILD_BOOT_ATTEMPTS, CHILD_READY_TIMEOUT,
};
#[cfg(any(test, feature = "test-support"))]
pub use boot::{outside_kill_delay, MismatchSeen};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use channel::test_shared_writer;
#[cfg(any(test, feature = "test-support"))]
pub use channel::PartialFrame;
pub use channel::{
    ChildChannel, ChildLost, FrameWait, LeaseRenewal, LossCause, MailboxBound, RunLeaseLine,
    SendFailure, WorkerKillMark, CHANNEL_LOST_GRACE, CHILD_KILL_WAIT, CHILD_STOP_TIMEOUT,
    FRAME_WRITE_BOUND,
};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use exit::RUN_LEASE_ENDED_TEXT;
pub use exit::{log_core_stopped_child, ChildExit, EndWithoutTask, ExitState, LossReading};
#[cfg(any(test, feature = "test-support"))]
pub use exit::{ExitMeaning, ReapedExit};
#[cfg(all(test, target_os = "linux"))]
pub use exit_watch::POLLED_EXIT_INTERVAL;
use perennial_core_model::core::child_command::ChildCommand;
pub use reception::{Reception, ReceptionState};
pub use relay::{
    admit_run, attempt_of_frame, Admission, Admissions, AttemptCallFuture, AttemptCalls,
    AttemptRoute, RelayEnd, RunFenceFacts, WorkerAttemptCalls,
};
#[cfg(any(test, feature = "test-support"))]
pub use socket::SOCKET_BUFFER_BYTES;
pub use source::{ChildSource, SpawnFuture};
#[cfg(any(test, feature = "test-support"))]
pub use spawner::KillOutcome;
pub use spawner::{
    wait_for_exit, ChildId, PreloadMode, PreloadPlan, PreloadStart, SpawnError, SpawnedChild,
    Spawner, SpawnerHandle, SpawnerStartError, SpawnerStopReport,
};
