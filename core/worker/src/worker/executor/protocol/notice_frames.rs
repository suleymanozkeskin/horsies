//! The frames of the notice pipeline (`on_notice`): whether a child forwards
//! the feed events that it committed, the batch of those events on its way to
//! the parent, and the facts of a span that the worker ended.
//!
//! Pure: no I/O.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::run_workflow::RunWorkflow;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::core::defaults::FEED_GROUP_EVENTS_MAXIMUM;
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::events::{AttemptNumber, QueueName, RunTrace, TaskName, WorkerIdText};

/// Whether a child that commits feed events sends them to the parent. The
/// parent says so in the init frame: it forwards events to a handler child
/// only when the app has a handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeForwarding {
    /// The child buffers the feed events that its transactions commit and
    /// sends them in `notice_events` frames. It reads them from its own
    /// transaction before the commit.
    Forwarded,
    /// The child reads and builds nothing for the notices.
    NotForwarded,
}

impl NoticeForwarding {
    /// The text on the wire.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Forwarded => "forwarded",
            Self::NotForwarded => "not_forwarded",
        }
    }

    /// The value of a wire text; `None` for another text. Pure.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "forwarded" => Some(Self::Forwarded),
            "not_forwarded" => Some(Self::NotForwarded),
            _ => None,
        }
    }
}

/// The packed feed events that a child committed, on their way to the
/// parent: 1 to [`FEED_GROUP_EVENTS_MAXIMUM`] events in the bytes of one
/// group (`feed::packed`). The parent decodes them; the child decodes
/// nothing and reads no registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoticeBatch {
    event_count: u16,
    packed: Vec<u8>,
}

/// A batch with no event, or with more than [`FEED_GROUP_EVENTS_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "a notice_events frame carries 1 to {max} events, not {count}",
    max = FEED_GROUP_EVENTS_MAXIMUM
)]
pub struct NoticeCountOutOfBounds {
    pub count: usize,
}

/// A stored event count that is no batch: below zero (no group holds a
/// negative number of events), or outside the bounds of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum StoredNoticeCountRefused {
    #[error("a stored feed group holds {stored} events, a count below zero")]
    Negative { stored: i16 },
    #[error(transparent)]
    OutOfBounds(#[from] NoticeCountOutOfBounds),
}

impl NoticeBatch {
    /// The batch of a stored feed group of `stored` events in the bytes
    /// `packed`. A negative count is refused as such, never read as zero.
    ///
    /// Errors: [`StoredNoticeCountRefused`].
    pub fn of_stored_count(stored: i16, packed: Vec<u8>) -> Result<Self, StoredNoticeCountRefused> {
        let count = usize::try_from(stored)
            .map_err(|_negative| StoredNoticeCountRefused::Negative { stored })?;
        Ok(Self::new(count, packed)?)
    }

    /// The batch of `event_count` events in the bytes `packed`. The bytes
    /// are not read here: the parent decodes them and refuses a batch that
    /// does not decode.
    ///
    /// Errors: [`NoticeCountOutOfBounds`].
    pub fn new(event_count: usize, packed: Vec<u8>) -> Result<Self, NoticeCountOutOfBounds> {
        match u16::try_from(event_count) {
            Ok(count) if (1..=FEED_GROUP_EVENTS_MAXIMUM).contains(&event_count) => Ok(Self {
                event_count: count,
                packed,
            }),
            Ok(_) | Err(_) => Err(NoticeCountOutOfBounds { count: event_count }),
        }
    }

    /// The number of events in the bytes.
    pub fn event_count(&self) -> usize {
        usize::from(self.event_count)
    }

    /// The packed bytes of the events.
    pub fn packed(&self) -> &[u8] {
        &self.packed
    }
}

/// The facts of the span of an attempt that the worker ended: the worker
/// timed it out, killed its child, or lost the child. The child of such an
/// attempt is gone, so the span that it opened never ends. The parent sends
/// this frame to the handler child, which makes the span, only when the app
/// exports traces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerEndedSpanFrame {
    pub task_id: Uuid,
    pub task_name: TaskName,
    pub queue_name: QueueName,
    /// The attempt, from 1: the retry count of the row plus 1.
    pub attempt: AttemptNumber,
    /// The worker that claimed the task and ended the attempt.
    pub worker_id: WorkerIdText,
    /// The execution class of the child that ran the attempt.
    pub child_execution: ExecutionMode,
    /// How the attempt ended on its seat.
    pub seat_end: SeatEndCode,
    /// The code that the attempt row records: the `error.type` of the span.
    pub error_code: BuiltInCode,
    /// When the child took the task: the start of the span.
    pub started_at: DateTime<Utc>,
    /// When the end reached the worker: the end of the span.
    pub ended_at: DateTime<Utc>,
    /// The trace carrier that the send stored on the task row: the parent of
    /// the span.
    pub trace: RunTrace,
    /// The workflow node of the task: the claim of the attempt knows it.
    pub workflow: RunWorkflow,
}
