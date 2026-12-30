//! The liveness of every scenario worker, and the bounds that follow from it.
//!
//! The profile is short so that a killed worker is declared dead soon and its work is recovered soon after. The core
//! declares a worker dead after its death span: `self_stop_after + beat_interval + CHILD_KILL_WAIT +
//! liveness_margin` (`core/model/src/core/config/recovery.rs`, `RecoveryConfig::death_span_micros`). The profile sets three of
//! the four terms; the fourth is the constant of the core.

use std::time::Duration;

pub const CLAIM_LEASE: Duration = Duration::from_secs(3);
pub const BEAT_INTERVAL: Duration = Duration::from_secs(1);
pub const SELF_STOP_AFTER: Duration = Duration::from_secs(3);
pub const LIVENESS_MARGIN: Duration = Duration::from_secs(1);
pub const SHUTDOWN_WAIT_LIMIT: Duration = Duration::from_secs(10);
pub const MAX_DRAIN_TIME: Duration = Duration::from_secs(5);
pub const WAKE_UP_CRASH_LIMIT: u32 = 3;

/// How long the worker waits for a killed child process to be gone: `CHILD_KILL_WAIT_MICROS` of
/// `core/model/src/core/defaults.rs` (5 s), which the core does not export. The death span reads it, so the bounds below
/// follow the core; a change of the core constant changes the death span that a recovery needs.
pub const CHILD_KILL_WAIT: Duration = Duration::from_secs(5);

/// The silent span after which the other workers declare a worker dead: 10 s.
pub const DEATH_SPAN: Duration = Duration::from_secs(
    SELF_STOP_AFTER.as_secs()
        + BEAT_INTERVAL.as_secs()
        + CHILD_KILL_WAIT.as_secs()
        + LIVENESS_MARGIN.as_secs(),
);

/// The default `check_interval` of a worker's recovery pass: a dead worker is declared at a pass, two reads of its
/// beat count `DEATH_SPAN` apart.
pub const REAPER_PASS_INTERVAL: Duration = Duration::from_secs(30);

/// The reaper passes that a recovery may need after a kill: the first pass of the new worker can fall before the death
/// span ends, and the recovery of a wake-up runs at a later pass.
pub const RECOVERY_REAPER_PASSES: u32 = 3;

/// The boot of the new worker after the kill: its child processes start on a loaded machine (other agents build here).
pub const RECOVERY_BOOT_ALLOWANCE: Duration = Duration::from_secs(30);

/// From a worker kill to the next state of a recovered run: the death span, the reaper passes, and the boot of the new
/// worker.
pub const RECOVERY_BOUND: Duration = Duration::from_secs(
    DEATH_SPAN.as_secs()
        + RECOVERY_REAPER_PASSES as u64 * REAPER_PASS_INTERVAL.as_secs()
        + RECOVERY_BOOT_ALLOWANCE.as_secs(),
);

/// How long a gated step, a node or a state change may take to show on a loaded machine.
pub const STEP_BOUND: Duration = Duration::from_secs(60);
