//! The worker parent's end of the span frames: when the worker ends an
//! attempt itself, the handler child makes the span that the dead child never
//! ended.
//!
//! The parent knows the facts of the span from the claim and the placement:
//! the task, its queue, the attempt, the worker, the child kind, the time the
//! child took the task, the time the end reached the worker, the trace
//! carrier that the send stored and the origin of the task. The frame
//! ([`WorkerEndedSpanFrame`]) carries them; the handler child reads no
//! database.
//!
//! A worker whose app exports no traces has [`WorkerEndedSpans::NoSpans`]:
//! it builds no frame.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::spans::{SpanLink, SpanOffer};
use crate::worker::executor::protocol::WorkerEndedSpanFrame;
use crate::worker::executor::slots::ClaimedTask;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::events::{QueueName, TaskName, WorkerIdText};

/// Why a span frame was not built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpanFrameRefusal {
    /// The task name is over the bound of the frame.
    #[error("the task name of task {task_id} has {chars} characters; the bound is {bound}")]
    TaskNameOverBound {
        task_id: uuid::Uuid,
        chars: usize,
        bound: usize,
    },
    /// The queue name is over the bound of the frame.
    #[error("the queue name of task {task_id} has {chars} characters; the bound is {bound}")]
    QueueNameOverBound {
        task_id: uuid::Uuid,
        chars: usize,
        bound: usize,
    },
}

/// What the worker did for the span of one attempt that it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpanSent {
    /// The app exports no traces: nothing was built.
    NotWanted,
    /// The frame could not be built; nothing was sent.
    Refused(SpanFrameRefusal),
    /// The frame was offered to the queue of the handler child.
    Offered(SpanOffer),
}

/// What the end of an attempt that the worker decided gives the span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerDecidedEnd {
    /// How the attempt ended on its seat.
    pub seat_end: SeatEndCode,
    /// The code that the attempt row records.
    pub error_code: BuiltInCode,
    /// The execution class of the child that ran the attempt.
    pub child_execution: ExecutionMode,
    /// When the child took the task, on the wall clock of the worker.
    pub started_at: DateTime<Utc>,
    /// When the end reached the worker, on the wall clock of the worker.
    pub ended_at: DateTime<Utc>,
}

/// The span frame of the end `end` of the attempt of `task` on the worker
/// `worker_id`. Pure.
///
/// Errors: [`SpanFrameRefusal`] for a name over its bound.
pub fn worker_ended_span_frame(
    task: &ClaimedTask,
    worker_id: &WorkerIdText,
    end: WorkerDecidedEnd,
) -> Result<WorkerEndedSpanFrame, SpanFrameRefusal> {
    let task_name = TaskName::new(task.task_name.clone()).map_err(|over| {
        SpanFrameRefusal::TaskNameOverBound {
            task_id: task.task_id,
            chars: over.chars,
            bound: over.bound,
        }
    })?;
    let queue_name = QueueName::new(task.queue_name.clone()).map_err(|over| {
        SpanFrameRefusal::QueueNameOverBound {
            task_id: task.task_id,
            chars: over.chars,
            bound: over.bound,
        }
    })?;
    Ok(WorkerEndedSpanFrame {
        task_id: task.task_id,
        task_name,
        queue_name,
        attempt: task.retry.attempt(),
        worker_id: worker_id.clone(),
        child_execution: end.child_execution,
        seat_end: end.seat_end,
        error_code: end.error_code,
        started_at: end.started_at,
        ended_at: end.ended_at,
        trace: task.trace.clone(),
        workflow: task.workflow,
    })
}

/// Where the worker sends the facts of the spans of the attempts that it
/// ended.
#[derive(Debug, Clone)]
pub enum WorkerEndedSpans {
    /// The app exports no traces.
    NoSpans,
    /// The frames go to the handler child through `link`.
    ToHandlerChild {
        link: SpanLink,
        worker_id: WorkerIdText,
    },
}

impl WorkerEndedSpans {
    /// The attempt of `task` ended as the worker decided, with `end`: offer
    /// its span frame to the handler child. Never waits.
    pub fn attempt_ended(&self, task: &ClaimedTask, end: WorkerDecidedEnd) -> SpanSent {
        match self {
            Self::NoSpans => SpanSent::NotWanted,
            Self::ToHandlerChild { link, worker_id } => {
                match worker_ended_span_frame(task, worker_id, end) {
                    Ok(frame) => SpanSent::Offered(link.offer(frame)),
                    Err(refusal) => {
                        let log = task.log();
                        tracing::error!(
                            task_run_id = %task.task_id,
                            attempt = log.attempt.get(),
                            workflow_run_id = log.step.run_field(),
                            step_seq = log.step.seq_field(),
                            trace_id = log.trace_id.log_field(),
                            "the span of an attempt that the worker ended is not sent: {refusal}"
                        );
                        SpanSent::Refused(refusal)
                    }
                }
            }
        }
    }
}
