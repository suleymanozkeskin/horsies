//! The bounded values and the closed types that event fields hold.
//!
//! Each closed type derives `EventSchema`. The core's own closed types that
//! events hold as they are derive it where they are defined: `Execution`,
//! `StopReason`, `ShortageErrno`, and the metric label sets that an event
//! field shares (`ReleaseReason`, `ReplaceReason`, `RecoveryAction` of
//! `telemetry::labels`). Pure: no I/O.

use chrono::{DateTime, Utc};

use super::schema::{
    wire_text, CodeUnion, DecodeRefusal, EncodeRefusal, EventValue, ValueForm, WireValue,
};
use crate::catalog::CodeEnum;
use crate::core::boot_failure::ShortageErrno;
use crate::core::config::bounded::BoundedU32;
use crate::core::config::queue::MAX_QUEUE_NAME_BYTES;
use crate::core::config::worker_profile::{
    MAX_ISOLATED_CHILDREN, MAX_SHARED_ASYNC_CHILDREN, MAX_SHARED_THREAD_CHILDREN,
};
use crate::core::task::Execution;
use crate::core::{
    BuiltInTaskCode, ContractCode, OperationalCode, OutcomeCode, RetrievalCode, TaskErrorCode,
};
use crate::telemetry::trace_carrier::MAX_TRACE_CARRIER_BYTES;
use crate::worker::executor::protocol::{BoundedText, ProcessId};
use crate::worker_manifest::MAX_QUEUE_PRIORITY;

/// The most characters of a task name: the `task_name` column is
/// `varchar(255)`.
pub const MAX_EVENT_TASK_NAME_CHARS: usize = 255;

/// The most characters of a queue name: its byte bound. A character has at
/// least one byte, so every queue name fits in an event.
pub const MAX_EVENT_QUEUE_NAME_CHARS: usize = MAX_QUEUE_NAME_BYTES;

/// The most characters of a custom error code that an event carries. A longer
/// code is [`AttemptErrorCode::CustomOverBound`].
pub const MAX_EVENT_CUSTOM_CODE_CHARS: usize = 128;

/// The most characters of a stored trace carrier that an event carries: the
/// byte bound of the stored text. A character has at least one byte, so every
/// stored carrier fits in an event.
pub const MAX_EVENT_TRACE_CARRIER_CHARS: usize = MAX_TRACE_CARRIER_BYTES;

/// The most characters of a worker id that an event carries: the
/// `claimed_by_worker_id` column is `varchar(255)`, and a claim writes the
/// id there, so every worker id that claims fits in an event.
pub const MAX_EVENT_WORKER_ID_CHARS: usize = 255;

/// The largest attempt number. The retry count of a row is a Postgres
/// `integer` from 0, and the attempt is the retry count plus 1.
pub const MAX_ATTEMPT: u32 = i32::MAX as u32 + 1;

/// The largest retry count: the largest Postgres `integer`.
pub const MAX_RETRY_COUNT: u32 = i32::MAX as u32;

/// The largest retry budget of a task: its attempts are at most 32,767 (the
/// `smallint` attempt columns), so its retries after the first attempt are
/// at most [`crate::core::task::options::MAX_RETRIES`].
pub const MAX_TASK_RETRIES: u32 = crate::core::task::options::MAX_RETRIES;

/// The largest slot index. Slots are numbered from 0 across kinds: the
/// isolated slots, then the shared async slots, then the shared thread
/// slots.
pub const MAX_SLOT_INDEX: u32 =
    MAX_ISOLATED_CHILDREN + MAX_SHARED_ASYNC_CHILDREN + MAX_SHARED_THREAD_CHILDREN - 1;

/// The name of a task.
pub type TaskName = BoundedText<MAX_EVENT_TASK_NAME_CHARS>;

/// The name of a queue.
pub type QueueName = BoundedText<MAX_EVENT_QUEUE_NAME_CHARS>;

/// The text of a custom error code, at most [`MAX_EVENT_CUSTOM_CODE_CHARS`]
/// characters.
pub type CustomCodeText = BoundedText<MAX_EVENT_CUSTOM_CODE_CHARS>;

/// The text of a stored trace carrier, at most
/// [`MAX_EVENT_TRACE_CARRIER_CHARS`] characters.
pub type TraceCarrierText = BoundedText<MAX_EVENT_TRACE_CARRIER_CHARS>;

/// The id of a worker, at most [`MAX_EVENT_WORKER_ID_CHARS`] characters.
pub type WorkerIdText = BoundedText<MAX_EVENT_WORKER_ID_CHARS>;

/// The number of an attempt of a task, from 1: its retry count plus 1.
pub type AttemptNumber = BoundedU32<1, MAX_ATTEMPT>;

/// The retry budget of a task: how many retries follow its first attempt,
/// from 0.
pub type MaxRetries = BoundedU32<0, MAX_TASK_RETRIES>;

/// The retries that a task has left after an attempt, from 0.
pub type RetriesLeft = BoundedU32<0, MAX_TASK_RETRIES>;

/// The retry count of a task after a retry was scheduled, from 1.
pub type RetryCount = BoundedU32<1, MAX_RETRY_COUNT>;

/// The priority of a queue: 1 is claimed first, 100 last.
pub type Priority = BoundedU32<1, MAX_QUEUE_PRIORITY>;

/// The index of a slot of a worker, from 0.
pub type SlotIndex = BoundedU32<0, MAX_SLOT_INDEX>;

/// How a run ended after an operator cancelled its task (`cancel_task` with
/// the policy `INCLUDE_RUNNING`). The cancel statement recorded the attempt as
/// `CANCELLED` and moved the task to history; what the body returned is
/// dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::EventSchema)]
pub enum OperatorCancelEnd {
    /// The body and its work ended after the cancel signal, within the
    /// cancel grace.
    ReturnedAfterSignal,
    /// A shared async run was alive after the cancel grace: its child sent
    /// the second cancel and stopped it.
    DroppedAfterGrace,
    /// The cancel came after the start write and before the body started:
    /// the body did not run.
    BeforeBody,
}

/// How a run ended after the worker stopped it because its claim was lost:
/// recovery or another claim took the task while the run held it. The worker
/// wrote nothing for the attempt; recovery or the later claim records the
/// task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub enum LostClaimEnd {
    /// The child reported the end of the stopped run, with the start of the
    /// attempt.
    ReportedByChild { start: AttemptStart },
    /// The worker killed the child before the child reported the end.
    ChildKilled,
    /// The child was lost before it reported the end.
    ChildLost,
}

/// When the attempt started: the time of the start write that set the task
/// RUNNING.
#[derive(Debug, Clone, Copy, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub enum AttemptStart {
    /// The time that the database returned to the child for its start
    /// write.
    Reported { started_at: DateTime<Utc> },
    /// The child reported no start time.
    NotReported,
}

/// The stored trace carrier of a task.
#[derive(Debug, Clone, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub enum RunTrace {
    /// The carrier text that the send stored on the task row.
    Carrier { text: TraceCarrierText },
    /// The task row has no carrier.
    NoCarrier,
}

/// The state of a task row after the sends of an end write whose span
/// ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::EventSchema)]
pub enum SpanEndState {
    /// No send reached the database with a lost answer: each send was not
    /// sent, or the database refused it in a way that may clear. The row is
    /// as before.
    RowUnchanged,
    /// At least one send reached the database and its answer was lost: it
    /// may have committed, whatever the sends after it gave.
    CommitUnknown,
}

/// Why a slot is down: a boot failure that can clear. The worker boots the
/// slot again later.
#[derive(Debug, Clone, Copy, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub enum SlotDownCause {
    /// A boot step failed with an errno of a resource limit.
    ResourceShortage { errno: ShortageErrno },
    /// The OS refused a thread that the child starts at boot.
    ThreadStartRefused,
    /// The child could not set up its database connection pool while
    /// another child of the worker served.
    ChildPoolSetupFailed,
    /// The child sent no ready frame within its ready bound while another
    /// child of the worker served.
    NotReadyInTime,
}
