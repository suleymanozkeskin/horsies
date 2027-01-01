//! The defaults of the v9 configuration, in one table.
//!
//! The client signatures still show their defaults (they are part of each
//! frozen API), but the code generators write them from this table, and a test
//! of each client pins its signature defaults to it. So no client holds a copy
//! of a default.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::core::config::broker::{BROKER_POOL_SIZE_DEFAULT, POOL_IDLE_CLOSE_DEFAULT_SECONDS};
use crate::core::config::queue::DEFAULT_QUEUE_PRIORITY;
use crate::core::defaults::DEFAULT_SHUTDOWN_WAIT_LIMIT_MICROS;
use crate::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES;

/// One day, in seconds.
const DAY_SECONDS: u64 = 86_400;

/// The defaults of `Database`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseDefaults {
    pub pool_size: u32,
    pub acquire_timeout: Duration,
    pub recycle_after: Duration,
    pub close_idle_after: Duration,
    pub tcp_user_timeout: Duration,
}

/// The defaults of `Cluster`. The cluster cap is unlimited by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterDefaults {
    pub stored_value_limit_bytes: u64,
    pub repeat_records: Duration,
    pub worker_snapshots: Duration,
    pub incident_records: Duration,
    pub batches_at_once: u32,
    pub lock_entries_for_other_apps: u32,
}

/// The defaults of `WorkflowPolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowPolicyDefaults {
    pub wake_up_time_limit: Duration,
    pub wake_up_time_slice: Duration,
    pub linger: Duration,
}

/// The defaults of `Worker`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerDefaults {
    pub claim_lease: Duration,
    pub beat_interval: Duration,
    pub self_stop_after: Duration,
    pub liveness_margin: Duration,
    pub shutdown_wait_limit: Duration,
}

/// The defaults of `Scheduler`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerDefaults {
    pub check_interval: Duration,
}

/// The defaults of the queue of a definition that names none: the queue
/// `default` at [`DEFAULT_QUEUE_PRIORITY`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueDefaults {
    pub priority: u32,
}

/// The defaults of a workflow definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowDefaults {
    pub max_steps_per_segment: u32,
}

/// The defaults of the bound of one app call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallDefaults {
    pub give_up_after: Duration,
}

/// Every default of the v9 configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientDefaults {
    pub call: CallDefaults,
    pub database: DatabaseDefaults,
    pub cluster: ClusterDefaults,
    pub workflow_policy: WorkflowPolicyDefaults,
    pub worker: WorkerDefaults,
    pub scheduler: SchedulerDefaults,
    pub workflow: WorkflowDefaults,
    pub queue: QueueDefaults,
}

/// The defaults of the v9 configuration.
pub const CLIENT_DEFAULTS: ClientDefaults = ClientDefaults {
    call: CallDefaults {
        give_up_after: Duration::from_secs(5),
    },
    database: DatabaseDefaults {
        pool_size: BROKER_POOL_SIZE_DEFAULT,
        acquire_timeout: Duration::from_secs(30),
        recycle_after: Duration::from_secs(30 * 60),
        close_idle_after: Duration::from_secs(POOL_IDLE_CLOSE_DEFAULT_SECONDS as u64),
        tcp_user_timeout: Duration::from_secs(30),
    },
    cluster: ClusterDefaults {
        stored_value_limit_bytes: DEFAULT_STORED_VALUE_LIMIT_BYTES,
        repeat_records: Duration::from_secs(DAY_SECONDS),
        worker_snapshots: Duration::from_secs(7 * DAY_SECONDS),
        incident_records: Duration::from_secs(30 * DAY_SECONDS),
        batches_at_once: 4,
        lock_entries_for_other_apps: 1_000,
    },
    workflow_policy: WorkflowPolicyDefaults {
        wake_up_time_limit: Duration::from_secs(60),
        wake_up_time_slice: Duration::from_secs(10),
        linger: Duration::from_secs(2),
    },
    worker: WorkerDefaults {
        claim_lease: Duration::from_secs(60),
        beat_interval: Duration::from_secs(30),
        self_stop_after: Duration::from_secs(120),
        liveness_margin: Duration::from_secs(30),
        shutdown_wait_limit: Duration::from_micros(DEFAULT_SHUTDOWN_WAIT_LIMIT_MICROS),
    },
    scheduler: SchedulerDefaults {
        check_interval: Duration::from_secs(1),
    },
    workflow: WorkflowDefaults {
        max_steps_per_segment: 1_000,
    },
    queue: QueueDefaults {
        priority: DEFAULT_QUEUE_PRIORITY,
    },
};
