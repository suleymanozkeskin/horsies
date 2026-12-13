//! The bounds of frame fields (Python `core/models/worker_profile.py`,
//! `core/models/tasks.py`).
//!
//! Text bounds count characters (Unicode scalar values), as Python's `len`.

use super::values::BoundedCount;
use crate::core::config::recovery::SELF_STOP_AFTER_MAX_MS;
pub use crate::worker::retry::{MAX_CANCEL_GRACE_MS, MIN_CANCEL_GRACE_MS};
use crate::worker::retry::{MAX_TASK_TIMEOUT_MS, MIN_TASK_TIMEOUT_MS};

/// A report of work left on a task loop names at most this many tasks.
pub const MAX_LEFTOVER_TASK_NAMES: usize = 10;
/// Each name in such a report has at most this many characters.
pub const MAX_LEFTOVER_NAME_CHARS: usize = 200;
/// The exception type name of a boot failure.
pub const MAX_BOOT_ERROR_NAME_CHARS: usize = 200;
/// The exception text of a boot failure.
pub const MAX_BOOT_DETAIL_CHARS: usize = 2000;
/// The source line that a blocked loop ran.
pub const MAX_BLOCKED_WHERE_CHARS: usize = 500;
/// The detail of a worker-level failure in a child (Python
/// `MAX_FAILED_REASON_CHARS`). One character takes at most 12 bytes as JSON
/// text, so the detail stays well under the metadata bound.
pub const MAX_FAILURE_DETAIL_CHARS: usize = 64 * 1024;
/// The reason of a fork failure or a preload refusal (Python
/// `core/worker/preload_main.py`, the refusal bound).
pub const MAX_PRELOAD_REASON_CHARS: usize = 4096;
/// The reason of a refusal of stored options. The parent builds it from the
/// stored text and cuts it to this bound.
pub const MAX_REFUSAL_REASON_CHARS: usize = 4096;

/// The most events of one `events` frame. A frame carries one event or
/// more.
pub const MAX_EVENTS_PER_FRAME: usize = 256;
/// The most bytes of the wire form of one event in an `events` frame. The
/// largest wire event of contract 21 has 65,708 bytes (the test
/// `the_largest_event_of_the_contract_is_inside_the_frame_bound_and_the_bound_is_set_from_it`
/// computes it from the closed types of the contract, with every text at its
/// bound and 6 JSON bytes for each character). It is a child process incident
/// whose suspect groups take the most bytes that the stored incident row
/// holds (`INCIDENT_SUSPECTS_MAXIMUM`, 65,536 bytes: the wire form of a group
/// holds the facts of the stored group and none of its field names, so it is
/// never larger), and 172 bytes for the other fields. The next event in size
/// is the end of a workflow run with 6,799 bytes (a reason of 1,024
/// characters and a declared error code of 64 characters). The bound is
/// 66 KiB (67,584 bytes), which leaves 1,876 bytes for a field that a later
/// contract version adds. An `events` frame of 256 such events has at most
/// 16.5 MiB, far inside [`super::header::MAX_BODY_BYTES`].
pub const MAX_EVENT_WIRE_BYTES: usize = 66 * 1024;
/// The most event handlers of one handler child, and so the most entries of
/// one `handler_stats` frame.
pub const MAX_EVENT_HANDLERS: usize = 32;
/// The most characters of the name of an event handler. A name has one
/// character or more.
pub const MAX_HANDLER_NAME_CHARS: usize = 255;

/// The longest run lease that a frame carries, in milliseconds: the
/// largest `self_stop_after_ms` liveness bound (one hour). The parent
/// never sends a lease longer than its own liveness self-stop bound.
pub const MAX_RUN_LEASE_MS: u64 = SELF_STOP_AFTER_MAX_MS;

/// The most seats of one shared async child.
pub const MAX_SEATS_PER_SHARED_ASYNC_CHILD: u64 = 1000;
/// The most seats of one shared thread child.
pub const MAX_SEATS_PER_SHARED_THREAD_CHILD: u64 = 256;
/// The most connections of one pool of a child.
pub const MAX_CHILD_POOL_CONNECTIONS: u64 = 1000;
/// The most threads of the default executor of a shared async child.
pub const MAX_EXECUTOR_THREADS: u64 = 256;

/// The deadline of a task, in milliseconds after the child takes it.
pub type TaskTimeoutMs = BoundedCount<MIN_TASK_TIMEOUT_MS, MAX_TASK_TIMEOUT_MS>;
/// The time an async task gets to stop after its first cancel, in
/// milliseconds.
pub type CancelGraceMs = BoundedCount<MIN_CANCEL_GRACE_MS, MAX_CANCEL_GRACE_MS>;
/// The time that a run lease leaves, in milliseconds after the child
/// received its frame. 0 is valid: the lease ended at the send.
pub type RunLeaseMs = BoundedCount<0, MAX_RUN_LEASE_MS>;
/// The seats of a shared async child.
pub type AsyncSeats = BoundedCount<1, MAX_SEATS_PER_SHARED_ASYNC_CHILD>;
/// The seats of a shared thread child.
pub type ThreadSeats = BoundedCount<1, MAX_SEATS_PER_SHARED_THREAD_CHILD>;
/// The default executor threads of a shared async child.
pub type ExecutorThreads = BoundedCount<1, MAX_EXECUTOR_THREADS>;
/// The connections a child pool keeps open when idle.
pub type PoolMinSize = BoundedCount<0, MAX_CHILD_POOL_CONNECTIONS>;
/// The most connections of a child pool.
pub type PoolMaxSize = BoundedCount<1, MAX_CHILD_POOL_CONNECTIONS>;
/// The connections of the pool that task code opens when it sends.
pub type TaskSendPool = BoundedCount<1, MAX_CHILD_POOL_CONNECTIONS>;
/// The connections of the pool of a shared child for the bodies of its
/// database steps; 0 opens no such pool.
pub type DatabaseStepConnections = BoundedCount<0, MAX_CHILD_POOL_CONNECTIONS>;
/// The most time that a draining shared child runs before the worker kills
/// it, in milliseconds (the `u64` of the worker manifest).
pub type MaxDrainTimeMs = BoundedCount<1, { u64::MAX }>;
/// The most time of a child's start hook, in milliseconds (the `u64` of the
/// worker manifest).
pub type StartHookMs = BoundedCount<1, { u64::MAX }>;
/// The registered stored value limit of the cluster, in bytes: the bounds
/// of `horsies_cluster_settings.stored_value_limit`.
pub type StoredValueLimitBytes = BoundedCount<
    { crate::broker::registries::STORED_VALUE_MIN_BYTES.unsigned_abs() },
    { crate::broker::registries::STORED_VALUE_MAXIMUM.unsigned_abs() },
>;
