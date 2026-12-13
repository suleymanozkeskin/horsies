//! The answers of the reads and the waits.
//!
//! An answer holds what the call found. A refusal is never an answer: an
//! absent run, an erased value and a refused argument are refusals. A wait that
//! reaches its bound is an answer (`TimedOut`), because v9 gives it a value of
//! its own and not a refusal class.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::output_chunks::OutputChunkRow;
use crate::broker::repeat::PageCursorText;
use crate::broker::workflow_reads::{WorkflowRunDetail, WorkflowStepKind, WorkflowStepRecord};
use crate::broker::workflow_waits::ChangeToken;
use crate::catalog::{RunEndKind, TaskRunStateCode, WorkflowRunStateCode};
use crate::core::history::reads::TaskRunEndRecord;
use crate::events::FeedNotice;
use crate::workflow_engine::hooks::model::HookRun;
use crate::workflow_engine::signals::ReplyNotComingCause;

/// A stored value after the value codec decoded it: plain canonical bytes of
/// a value whose key is not erased.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainValue(Vec<u8>);

impl PlainValue {
    /// The plain value with these bytes.
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// The bytes of the value.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes of the value, by value.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// A value that a wait saw, with the token of the version it saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen<V> {
    pub value: V,
    /// The next wait of the same fact passes it as `after`.
    pub token: ChangeToken,
    /// The versions between the token that the wait was given and this one.
    pub skipped: u32,
}

/// The facts of a published value that a run holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedFact {
    pub value: PlainValue,
    /// 1 at the first publish of the name, plus 1 at each later publish.
    pub publish_count: i32,
}

/// What a read of one published value found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishedRead {
    /// The latest value of the name.
    Published(PublishedFact),
    /// The run declares the name and has not published it yet.
    NotPublishedYet,
}

/// What a wait for the end of a task run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskWaitAnswer {
    /// The run ended: the end record holds how and with which value.
    Ended(Box<TaskRunEndRecord>),
    /// The bound passed while the run was open, in this state.
    TimedOut { last_state: TaskRunStateCode },
}

/// What a wait for the end of a workflow run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowWaitAnswer {
    /// The run ended: the detail holds how and with which value.
    Ended(Box<WorkflowRunDetail>),
    /// The bound passed while the run was open, in this state.
    TimedOut { state: WorkflowRunStateCode },
}

/// What a wait for a change of the state of a workflow run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateChangeAnswer {
    /// The state changed past the token. The detail is read after the wake, so
    /// it can be newer than the token: the next wait after the token answers at
    /// once with the same state or a newer one, and no change is lost.
    Changed(Seen<Box<WorkflowRunDetail>>),
    /// The bound passed with no change (or the run ended with no change past the token).
    TimedOut { state: WorkflowRunStateCode },
}

/// What a wait for a published value of a task run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPublishedWaitAnswer {
    Published(Seen<PlainValue>),
    /// The bound passed, or the run ended with no value newer than the token.
    TimedOut {
        last_state: TaskRunStateCode,
    },
}

/// What a wait for a published value of a workflow run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowPublishedWaitAnswer {
    Published(Seen<PlainValue>),
    /// The bound passed, or the run ended with no value newer than the token.
    TimedOut {
        state: WorkflowRunStateCode,
    },
}

/// What a wait for output chunks found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputWaitAnswer {
    /// The chunks after the position that the call gave, in order.
    Chunks {
        /// The chunks only, in order: the end marker is not one of them.
        chunks: Vec<OutputChunkRow>,
        /// The number of the end marker row when the output reached its bound
        /// within these rows.
        end_marker: Option<i32>,
        has_more: bool,
        attempt_ended: bool,
    },
    /// The run ended and holds no chunk after the position.
    Done(Box<TaskRunEndRecord>),
    /// The bound passed with no chunk and no end.
    TimedOut { last_state: TaskRunStateCode },
}

/// What a wait for the reply to a signal found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyAnswer {
    Replied(PlainValue),
    /// The receiver ended and no reply can come.
    NotComing {
        cause: ReplyNotComingCause,
        receiver_end: RunEndKind,
    },
    /// The bound passed; the receiver was in this state at the last read.
    TimedOut {
        receiver_state: WorkflowRunStateCode,
    },
}

/// What a read of the end hooks of a run or a step found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndHooksAnswer {
    /// The runs that the hooks started, in hook index order.
    Started(Vec<HookRun>),
    /// The subject has not ended, so its hooks have not started.
    SubjectNotEnded,
}

/// One page of a list read in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// The cursor of the page after this one; none at the end of the list.
    pub next: Option<PageCursorText>,
}

/// A page of the steps of a workflow run.
pub type StepsPage = Page<WorkflowStepRecord>;

/// One event of the history of a workflow run: when it happened, the event as
/// the event contract states it, and for a step that a run recorded, the kind
/// of the step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEventRead {
    pub at: DateTime<Utc>,
    pub notice: FeedNotice,
    /// The kind of the step of a step record event; none for every other event.
    pub step_kind: Option<WorkflowStepKind>,
}

/// A page of the history of a workflow run.
pub type HistoryPage = Page<HistoryEventRead>;
