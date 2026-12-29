//! The event loop watch of a JavaScript child: the marks of the JavaScript
//! main thread's loop, which the core's watch thread reads (`HostLoop`).
//!
//! - The package's timer calls `loopTurned()` every `HOST_LOOP_TURN_TICK`
//!   (100 ms).
//! - Before the synchronous part of each body call, the package marks the
//!   [`LoopOccupant`] of the body: `loopHold(taskId)` for a task run,
//!   `loopHoldWakeUp(workflowRunId)` for code of a wake-up. After it comes
//!   `loopRelease()`. On Node the culprit method of the package also marks the
//!   occupant at each continuation after an `await`.
//! - The encode of a returned value counts toward the block: it runs code of
//!   the program (a getter), and the package opens no span around it.
//! - `endPathEnter()` and `endPathLeave()` bracket work of the library alone:
//!   its time is not charged to the block. A user callback inside it (a conversion, a check, a default
//!   function) is bracketed with `userCodeEnter()` and `userCodeLeave()`: its
//!   time is charged. A turn while a bracket is open, a leave with no enter,
//!   and a leave of the other kind are `CLIENT_DEFECT`.
//! - A shared async child watches the loop: when it has not turned for
//!   `LOOP_BLOCK_LIMIT` (5 s), the child sends one `loop_blocked` frame and
//!   the parent kills it. An isolated child and a handler child watch no
//!   loop; their marks are written and not read.
//! - Each mark is a short write, safe from the JavaScript thread. A mark
//!   before the serve is a defect of the package: the serve makes the loop.

use std::sync::{Arc, OnceLock};

use napi_derive::napi;
use perennial_core::host::{HostLoop, LoopSpanDefect};

use crate::call::guard::sync_call;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::values::boundary::uuid_of_text;

/// Whose code a body is on the event loop. The core names it when that code
/// blocks the loop.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoopOccupant {
    /// The body of a task on a seat of its own.
    TaskRun { task_run_id: String },
    /// Code of a wake-up of this workflow run: its durable body or its graph
    /// builder, or an inline step or a database step that runs inside it.
    WakeUp { workflow_run_id: String },
}

/// The loop of this process, once the serve made it.
static HOST_LOOP: OnceLock<Arc<HostLoop>> = OnceLock::new();

/// The loop is made already: a second serve in one process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoopMadeAlready;

/// Make the loop of this process, for the serve. A second make is refused.
pub fn make_host_loop() -> Result<Arc<HostLoop>, LoopMadeAlready> {
    let made = Arc::new(HostLoop::new());
    HOST_LOOP
        .set(Arc::clone(&made))
        .map(|()| made)
        .map_err(|_made_before| LoopMadeAlready)
}

/// Run `mark` on the loop of this process; before the serve it is
/// `CLIENT_DEFECT`.
fn with_loop(subject: &'static str, mark: impl FnOnce(&HostLoop)) -> Envelope<()> {
    sync_call(subject, || match HOST_LOOP.get() {
        Some(host_loop) => {
            mark(host_loop);
            Envelope::Value(())
        }
        None => Envelope::Thrown(NativeThrown::ClientDefect {
            subject: subject.to_owned(),
            rule: "the loop marks start after the serve of the child".to_owned(),
        }),
    })
}

/// `CLIENT_DEFECT` for a span call that the loop refused: the package's
/// brackets are paired and synchronous.
fn refused_span(subject: &'static str, defect: LoopSpanDefect) -> NativeThrown {
    NativeThrown::ClientDefect {
        subject: subject.to_owned(),
        rule: defect.to_string(),
    }
}

/// Run the span call `mark` on the loop of this process.
fn with_span(
    subject: &'static str,
    mark: impl FnOnce(&HostLoop) -> Result<(), LoopSpanDefect>,
) -> Envelope<()> {
    sync_call(subject, || match HOST_LOOP.get() {
        Some(host_loop) => match mark(host_loop) {
            Ok(()) => Envelope::Value(()),
            Err(defect) => Envelope::Thrown(refused_span(subject, defect)),
        },
        None => Envelope::Thrown(NativeThrown::ClientDefect {
            subject: subject.to_owned(),
            rule: "the loop marks start after the serve of the child".to_owned(),
        }),
    })
}

/// The loop of the JavaScript main thread turned now. A turn while an
/// end-path or user-code bracket is open is `CLIENT_DEFECT`.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn loop_turned() -> Envelope<()> {
    with_span("loop_turned", HostLoop::turned)
}

/// Work of the library alone starts on the loop: its time is not charged to
/// the block until `endPathLeave`.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn end_path_enter() -> Envelope<()> {
    with_span("end_path_enter", HostLoop::enter_end_path)
}

/// The work that `endPathEnter` started ends.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn end_path_leave() -> Envelope<()> {
    with_span("end_path_leave", HostLoop::leave_end_path)
}

/// A user callback starts (task code): its time is charged until
/// `userCodeLeave`, also inside an end path.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn user_code_enter() -> Envelope<()> {
    with_span("user_code_enter", HostLoop::enter_user_code)
}

/// The user callback that `userCodeEnter` started ends.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn user_code_leave() -> Envelope<()> {
    with_span("user_code_leave", HostLoop::leave_user_code)
}

/// The loop runs code of the run of task `taskId` now. A task id that is not
/// a UUID text is `CLIENT_DEFECT`: the package gives the ids of its runs.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn loop_hold(task_id: String) -> Envelope<()> {
    match uuid_of_text("taskId", &task_id) {
        Ok(task_id) => with_loop("loop_hold", |host_loop| host_loop.hold(task_id)),
        Err(refusal) => Envelope::Thrown(refusal.into()),
    }
}

/// The loop runs code of the wake-up of the workflow run `workflowRunId` now
/// ([`LoopOccupant::WakeUp`]). An id that is not a UUID text is
/// `CLIENT_DEFECT`: the bridge gave the package the id.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn loop_hold_wake_up(workflow_run_id: String) -> Envelope<()> {
    match uuid_of_text("workflowRunId", &workflow_run_id) {
        Ok(run) => with_loop("loop_hold_wake_up", |host_loop| host_loop.hold_wake_up(run)),
        Err(refusal) => Envelope::Thrown(refusal.into()),
    }
}

/// The loop runs code of no run and of no wake-up now.
#[napi(ts_return_type = "NativeEnvelope<undefined>")]
pub fn loop_release() -> Envelope<()> {
    with_loop("loop_release", HostLoop::release)
}
