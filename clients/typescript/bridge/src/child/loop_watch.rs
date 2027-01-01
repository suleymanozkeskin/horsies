//! The event loop watch of a JavaScript child: the marks of the JavaScript
//! main thread's loop, which the core's watch thread reads (`HostLoop`).
//!
//! - The package's timer calls `loopTurned()` every `HOST_LOOP_TURN_TICK`
//!   (100 ms).
//! - The package marks the [`LoopOccupant`] whose code the loop runs: around
//!   the synchronous part of each body call, and on Node also around each
//!   continuation after an `await`. A mark is no call: the package writes it
//!   into the [`HolderCell`] of the loop, whose memory `loopHolder()` gives.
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
//! - Each call here is a short write, safe from the JavaScript thread. A call
//!   before the serve is a defect of the package: the serve makes the loop.

use std::ptr;
use std::sync::{Arc, OnceLock};

use napi::bindgen_prelude::{check_status, sys, ToNapiValue};
use napi_derive::napi;
use perennial_core::host::{HolderCell, HolderCode, HostLoop, LoopSpanDefect, HOLDER_VERSION_STEP};

use crate::call::guard::sync_call;
use crate::call::thrown::{Envelope, NativeThrown};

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

/// The mark of whose code the loop runs, as the package writes it: the memory
/// and the numbers of a [`HolderCell`], with the rule of its writer. The
/// JavaScript thread is the one writer.
#[napi(object, object_from_js = false)]
pub struct NativeLoopHolderCell {
    /// Words of 32 bits: the state, then the id of the run or the wake-up in
    /// four words.
    #[napi(ts_type = "ArrayBuffer")]
    pub memory: HolderMemory,
    /// The codes of a state.
    pub no_run: u32,
    pub run: u32,
    pub wake_up: u32,
    pub being_written: u32,
    /// What a state grows by for each new id.
    pub version_step: u32,
}

impl NativeLoopHolderCell {
    fn of(cell: &'static HolderCell) -> Self {
        Self {
            memory: HolderMemory(cell),
            no_run: HolderCode::NoRun.number(),
            run: HolderCode::Run.number(),
            wake_up: HolderCode::WakeUp.number(),
            being_written: HolderCode::BeingWritten.number(),
            version_step: HOLDER_VERSION_STEP,
        }
    }
}

/// The memory of the cell of the loop of this process, which lives until the
/// process ends.
///
/// JavaScript gets it as an `ArrayBuffer` that is not shared: Node-API makes no
/// `SharedArrayBuffer` on memory that it is given. The standard of JavaScript gives
/// `Atomics.store` an order that other threads see only in a shared buffer. The
/// engines make the same store in each buffer, and the cell relies on that: V8 has
/// one built-in function for it, which stores with the order `SeqCst`, and
/// JavaScriptCore makes an atomic exchange. Another engine needs a look at its store.
pub struct HolderMemory(&'static HolderCell);

impl ToNapiValue for HolderMemory {
    /// An `ArrayBuffer` on the memory of the cell itself: what JavaScript
    /// writes there, the watch thread reads.
    ///
    /// Errors: the status of a runtime that makes no `ArrayBuffer` on memory
    /// outside of its heap. Node and Bun make one.
    unsafe fn to_napi_value(env: sys::napi_env, memory: Self) -> napi::Result<sys::napi_value> {
        let mut buffer = ptr::null_mut();
        check_status!(
            // SAFETY: the caller gives the live `env` of its JavaScript
            // thread. The memory is `HolderCell::BYTES` long and is never
            // freed, so no finalizer is needed. Its words are atomic, so a
            // write of JavaScript beside a read of the watch is no data race.
            unsafe {
                sys::napi_create_external_arraybuffer(
                    env,
                    memory.0.as_ptr().cast(),
                    HolderCell::BYTES,
                    None,
                    ptr::null_mut(),
                    &mut buffer,
                )
            },
            "the runtime makes no ArrayBuffer on the memory of the loop holder"
        )?;
        Ok(buffer)
    }
}

/// `CLIENT_DEFECT` for a call before the serve, which makes the loop.
fn before_the_serve(subject: &'static str) -> NativeThrown {
    NativeThrown::ClientDefect {
        subject: subject.to_owned(),
        rule: "the loop marks start after the serve of the child".to_owned(),
    }
}

/// The cell in which the package marks whose code the loop runs. The package
/// takes it once.
#[napi(ts_return_type = "NativeEnvelope<NativeLoopHolderCell>")]
pub fn loop_holder() -> Envelope<NativeLoopHolderCell> {
    sync_call("loop_holder", || match HOST_LOOP.get() {
        Some(host_loop) => Envelope::Value(NativeLoopHolderCell::of(host_loop.holder_cell())),
        None => Envelope::Thrown(before_the_serve("loop_holder")),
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
        None => Envelope::Thrown(before_the_serve(subject)),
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
