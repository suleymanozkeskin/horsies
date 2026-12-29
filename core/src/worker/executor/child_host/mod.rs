//! Child mode of a worker binary: the Rust child host.
//!
//! A Rust worker starts its own binary again with [`CHILD_MODE_ARGUMENT`],
//! the socket descriptor and the worker pid. The binary's entry checks
//! [`child_mode`] first; in child mode it calls [`run_child_host`] with its
//! task registry and exits with the code it returns. Code that `main` runs
//! before that call runs in each child too, as a Python child imports the
//! app again.
//!
//! The host speaks the same frames as the Python child and gives the same
//! guarantees: a begun-attempt hand-off from the worker parent with zero
//! child database connections on the plain task path, a result envelope only
//! after the body stopped, the deadline reports of each seat kind, the cancel
//! signal of a run ([`run_cancel_signal`], [`run_cancel_state`]) at the
//! deadline of a shared run and at a stop (`cancel_run`) in every child kind,
//! the reports of work a body left ([`spawn_in_run`]), and the protocol's
//! exit codes.
//!
//! A host program that runs task code outside the Rust runtime takes the
//! handle of a run in its async body ([`current_run`]) and registers the work
//! that it runs there as host-held work ([`RunHandle::register_host_work`]):
//! the cancel rounds ask such work to stop and do not drop it, and the run
//! keeps its seat until the host ends it. The code of a wake-up (a durable
//! body, a graph builder) takes such a handle too: the wake-up keeps its seat
//! until nothing of it is alive. A host that runs that code on an
//! event loop of its own gives the child its [`HostLoop`]
//! ([`EventLoopWatch::Host`]): a block of that loop is reported with
//! `loop_blocked`, as a blocked poll of a Rust future is. The host brackets
//! the end path of a returned result, so that its time is not charged to the
//! block (`HostLoop::enter_end_path`).
//!
//! A client that traces its task bodies gives the host a [`BodySpans`]: the
//! host runs each body inside the `tracing` span that it opens for the run
//! ([`BodyScope`]).
//!
//! A task child holds the run lease of its runs: the run frame brings the
//! first one, and the parent renews it after each covered beat pass. When it
//! ends while the child holds a run, the child ends itself with exit code
//! 83 ([`crate::frame_protocol::RUN_LEASE_ENDED_EXIT_CODE`]): no body runs
//! past the moment at which the reaper may recover its row, also when the
//! parent is stopped. A host program that reads the parent's frames itself
//! (the Python child) reads them through [`HostFrameLink`], which records the
//! leases, counts the runs and runs the watch on native threads.
//!
//! A host program with a core of its own next to the child host gives the
//! read of that core's state ([`HostCoreWatch::Host`]): a run that meets the
//! stopped host core before its start write or before its finalizing
//! marker ends the child with exit code 80 after its frame
//! ([`ChildHostExit::CoreStopped`]).
//!
//! A test runtime has a task child in its own process (`in_process_child`):
//! the same serve loops, on a runtime of their own.
//!
//! The same binary serves the handler child of a worker: an init frame of
//! the `handler` kind boots a child that runs the app's event handlers
//! ([`EventHandlerSet`]) and no task. Each handler runs on a thread of its
//! own with a bounded queue; a full queue drops and counts, and a handler
//! that fails or panics is counted and logged with its name while the
//! child lives. The child sends `handler_stats` frames every
//! [`HANDLER_STATISTICS_INTERVAL`].

mod args;
mod body_scope;
mod end_path;
mod ended_spans;
mod event_loop;
mod frame_writer;
mod handle_setup;
mod handler_host;
mod handlers;
mod host;
mod host_core;
mod host_link;
mod host_link_queue;
mod host_seat;
mod in_process_child;
mod link;
mod panic;
mod relay;
mod result_blocks;
mod role;
mod rss;
mod run;
mod run_lease;
mod seats;
mod shared_wake_ups;
mod wake_up_seat;
mod workflows;

#[cfg(test)]
mod boot_without_spans_tests;
#[cfg(test)]
mod cancel_tests;
#[cfg(test)]
mod deadline_hold;
#[cfg(test)]
mod end_path_latch_tests;
#[cfg(test)]
mod end_path_seat_tests;
#[cfg(test)]
mod end_path_tests;
#[cfg(test)]
mod ended_spans_tests;
#[cfg(test)]
mod frame_writer_tests;
#[cfg(test)]
mod handler_tests;
#[cfg(test)]
mod host_link_tests;
#[cfg(test)]
pub(crate) mod in_process;
#[cfg(test)]
mod isolated_end_path_tests;
#[cfg(test)]
mod notice_tap_tests;
#[cfg(test)]
mod relay_tests;
#[cfg(test)]
mod result_blocks_tests;
#[cfg(test)]
mod run_lease_tests;
#[cfg(test)]
mod seat_panic_tests;
#[cfg(test)]
mod stop_return_tests;
#[cfg(test)]
mod stored_form_vector_tests;
#[cfg(test)]
mod stuck_hold_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod unfit_body_tests;

use crate::host::running_body::{run_work, wake_up_body_scope};

pub use args::{child_mode, ChildArgs, ChildArgsError, ChildMode, CHILD_MODE_ARGUMENT};
pub use body_scope::{
    BodyCarrier, BodyOutcome, BodyRun, BodyRunKey, BodyScope, BodyScopeSource, BodySpans,
    RunWorkflow,
};
pub use end_path::{EndPathEntry, EndPathRefused, EndPathStep};
pub use ended_spans::{EndedAttempt, EndedSpanMaker, EndedSpanScope, HandlerSpanSource};
pub use event_loop::{
    EventLoopWatch, HostLoop, HostLoopProgram, LoopSpanDefect, HOST_LOOP_TURN_TICK,
};
pub use handle_setup::{child_handle_setup, ChildHandleRefused, ChildHandleSetup};
pub use handlers::{
    EventHandlerRefused, EventHandlerSet, HandlerChildApp, HandlerError, HANDLER_DRAIN,
    HANDLER_ERROR_LOG_EVERY, HANDLER_LAST_STATS_BOUND, HANDLER_QUEUE_EVENTS,
    HANDLER_STATISTICS_INTERVAL,
};
pub(crate) use host::CHILD_POOL_CHECKOUT_WAIT_SECONDS;
pub use host::{
    child_command, child_runtime_shape, default_child_runtime_shape, run_child_host, ChildApp,
    ChildHookFailure, ChildHostExit, ChildHostFacts, ChildLogSetup, ChildStartFacts,
    ChildStartFuture, ChildStartHook, NamedChildStartHook, CHILD_START_HOOK_BOUND,
};
pub use host_core::{
    HostCoreRead, HostCoreState, HostCoreStop, HostCoreWatch, CORE_STOPPED_FLUSH_BOUND,
};
pub use host_link::{
    start_host_frame_link, HostFrameLink, HostLinkEnd, HostLinkItem, NoItemWithin, NoRunHeld,
    HOST_LINK_FRAME_BOUND,
};
pub(crate) use host_seat::run_on_host_seat;
pub(in crate::worker::executor) use in_process_child::{
    ChildRuntime, FromChild, InProcessChild, StoppedChild,
};
pub use role::{process_role, thread_role, wait_inside_task_message, ProcessRole, ThreadRole};
pub use run_work::{
    current_run, end_path_latch, end_path_step, enter_end_path, in_end_path, run_cancel_signal,
    run_cancel_state, run_fencing_token, run_stop_request, run_task_attempt, spawn_in_run,
    CancelCause, EndPathLatch, HostStopState, HostWork, HostWorkRefused, RequestedStop,
    RunCancelSignal, RunCancelState, RunHandle, RunHandleRefused, RunSignalRefused,
    RunSpawnRefused, RunStopRequest, WorkStopCause, MAX_RUN_WORK,
};
pub(crate) use run_work::{with_blocking_inline_step_scope, Fire, InlineAttemptScope};
pub(crate) use wake_up_body_scope::{WakeUpBodyScope, WakeUpTime};
