//! The span of each attempt that the worker ended, made by the client in the
//! handler child.
//!
//! The task child opens the span of an attempt around its body, and a span
//! is exported only when it ends. When the worker ends the attempt itself
//! with no result frame of the child (an isolated task killed at its
//! timeout, a shared child killed for a blocked loop or past its deadlines,
//! a child lost with its exit seen), that span never ends. The worker sends
//! the handler child a `worker_ended_span` frame for such an attempt, only
//! when the app exports traces ([`WorkerEndedSpanFrame`]). An end that the
//! child reported, a shared run that its child ended at the deadline
//! included, has the span of the child: the worker sends no frame for it, so
//! one attempt has one span.
//!
//! A client that traces gives the handler child an [`EndedSpanMaker`] in
//! [`EndedSpanScope::MakeSpans`] (for example [`OtlpEndedSpanMaker`] built via
//! [`EndedSpanScope::otlp`] or [`EndedSpanScope::from_manifest`]). For each
//! frame the handler child calls [`EndedSpanMaker::make`] with the facts of the
//! span ([`EndedAttempt`]). With [`EndedSpanScope::NoSpans`] the child calls
//! nothing.
//!
//! The frame carries the origin of the task. The worker knows no more of a
//! graph node than that it is one (the start write of the child read the
//! workflow and the node), so the span of a graph node task has no workflow
//! attribute ([`EndedWorkflow::WorkflowNotKnown`]); the span of a plain task
//! has none either, by [`RunWorkflow::NotInWorkflow`]. The handler child
//! reads no database for a span.
//!
//! A `make` that panics is caught and logged once per process; the child
//! lives.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::body_scope::{BodyCarrier, RunWorkflow};
use super::panic::catch_body_panic;
use crate::catalog::{BuiltInCode, SeatEndCode};
use crate::client::config::OtlpEndpointText;
use crate::core::task::ExecutionMode;
use crate::events::AttemptNumber;
use crate::telemetry::otlp::{OtlpEndedSpanMaker, OtlpTraceError};
use crate::worker::executor::protocol::{TaskOrigin, WorkerEndedSpanFrame};
use crate::worker_manifest::WorkerEndedSpans;

/// What the handler child does for an attempt that the worker ended.
#[derive(Clone)]
pub enum EndedSpanScope {
    /// No span.
    NoSpans,
    /// The client makes the span of each such attempt.
    MakeSpans(Arc<dyn EndedSpanMaker>),
}

/// Where the handler child gets its [`EndedSpanScope`].
#[derive(Clone)]
pub enum HandlerSpanSource {
    /// The scope that the host built itself (a test child, an in-process
    /// host).
    Scope(EndedSpanScope),
    /// The setting of the worker: the handler child builds its scope from
    /// the `ended_spans` member of its init frame
    /// ([`EndedSpanScope::from_manifest`]). Every client that serves a
    /// worker uses this; none reads an endpoint itself.
    WorkerSetting,
}

impl EndedSpanScope {
    /// Exports each worker-ended attempt over OTLP/HTTP to `endpoint`.
    pub fn otlp(endpoint: &OtlpEndpointText) -> Result<Self, OtlpTraceError> {
        let maker = OtlpEndedSpanMaker::from_endpoint(endpoint)?;
        Ok(Self::MakeSpans(Arc::new(maker)))
    }

    /// Builds the handler child span scope from the worker manifest setting.
    pub fn from_manifest(spans: &WorkerEndedSpans) -> Result<Self, OtlpTraceError> {
        match spans {
            WorkerEndedSpans::NoSpans => Ok(Self::NoSpans),
            WorkerEndedSpans::MakeSpans { endpoint } => Self::otlp(endpoint),
        }
    }
}

/// The spans of the attempts that the worker ended, made by the client.
///
/// The handler child calls [`EndedSpanMaker::make`] once per attempt, on the
/// task that dispatches the frames of the parent. A slow `make` delays the
/// frames after it; it must not block on I/O.
pub trait EndedSpanMaker: Send + Sync {
    /// Make and end the span of `attempt`.
    fn make(&self, attempt: &EndedAttempt<'_>);
}

/// The workflow node of the task of an attempt that the worker ended, for
/// its span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndedWorkflow {
    /// The node is known: the task is a plain task.
    Known(RunWorkflow),
    /// A workflow node links the task, and the worker does not know which.
    /// The span has no workflow attribute.
    WorkflowNotKnown,
}

/// The facts of the span of one attempt that the worker ended: the same
/// facts as the span of a child, from the `worker_ended_span` frame.
#[derive(Debug, Clone, Copy)]
pub struct EndedAttempt<'a> {
    pub task_id: Uuid,
    pub task_name: &'a str,
    /// The queue of the task row.
    pub queue_name: &'a str,
    /// The attempt, from 1: the retry count of the row plus 1.
    pub attempt: AttemptNumber,
    /// The worker that claimed the task and ended the attempt.
    pub worker_id: &'a str,
    /// The execution class of the child that ran the attempt.
    pub execution: ExecutionMode,
    /// The workflow node of the task.
    pub workflow: EndedWorkflow,
    /// The trace carrier that the send stored on the task row.
    pub carrier: &'a BodyCarrier,
    /// How the attempt ended on its seat.
    pub seat_end: SeatEndCode,
    /// The code that the attempt row records: the `error.type` of the span.
    pub error_code: BuiltInCode,
    /// When the span starts: when the task reached its child (wall clock
    /// of the worker).
    pub started_at: DateTime<Utc>,
    /// When the end reached the worker (wall clock of the worker): the end
    /// of the span.
    pub ended_at: DateTime<Utc>,
}

/// What the span step did for one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndedSpanStep {
    /// The client made the span.
    Made,
    /// [`EndedSpanScope::NoSpans`]: the frame was not read.
    SpansOff,
    /// The `make` of the client panicked: the span is not complete.
    Panicked,
}

/// The spans of the attempts that the worker ended in a handler child.
pub(super) struct EndedSpans {
    scope: EndedSpanScope,
}

impl EndedSpans {
    /// The spans of `scope`.
    pub(super) fn of_this_process(scope: EndedSpanScope) -> EndedSpans {
        EndedSpans { scope }
    }

    /// No span.
    #[cfg(test)]
    pub(super) fn none() -> EndedSpans {
        EndedSpans {
            scope: EndedSpanScope::NoSpans,
        }
    }

    /// Make the span of the attempt of `frame`, when the scope makes
    /// spans. A panic of the client is caught and logged once per process.
    pub(super) fn make(&self, frame: &WorkerEndedSpanFrame) -> EndedSpanStep {
        let EndedSpanScope::MakeSpans(maker) = &self.scope else {
            return EndedSpanStep::SpansOff;
        };
        let carrier = BodyCarrier::of_trace(frame.task_id, &frame.trace);
        let attempt = EndedAttempt {
            task_id: frame.task_id,
            task_name: frame.task_name.as_str(),
            queue_name: frame.queue_name.as_str(),
            attempt: frame.attempt,
            worker_id: frame.worker_id.as_str(),
            execution: frame.child_execution,
            workflow: workflow_of(frame.origin),
            carrier: &carrier,
            seat_end: frame.seat_end,
            error_code: frame.error_code,
            started_at: frame.started_at,
            ended_at: frame.ended_at,
        };
        match catch_body_panic(|| maker.make(&attempt)) {
            Ok(()) => EndedSpanStep::Made,
            Err(panic) => {
                log_make_panic(frame.task_id, &panic.text, &MAKE_PANIC_LOGGED);
                EndedSpanStep::Panicked
            }
        }
    }
}

/// The workflow node of a task of `origin`. Pure.
fn workflow_of(origin: TaskOrigin) -> EndedWorkflow {
    match origin {
        TaskOrigin::Plain => EndedWorkflow::Known(RunWorkflow::NotInWorkflow),
        TaskOrigin::GraphNode => EndedWorkflow::WorkflowNotKnown,
    }
}

/// Whether this process logged a `make` that panicked.
static MAKE_PANIC_LOGGED: AtomicBool = AtomicBool::new(false);

/// Log at ERROR, once per `logged`, that the client panicked when it made
/// the span of an attempt of task `task_id`.
fn log_make_panic(task_id: Uuid, text: &str, logged: &AtomicBool) {
    match logged.swap(true, Ordering::Relaxed) {
        true => {}
        false => tracing::error!(
            task_id = %task_id,
            "the span of the attempt of task {task_id} that the worker ended panicked: {text}. \
             This span is not complete. Later panics are not logged.",
        ),
    }
}
