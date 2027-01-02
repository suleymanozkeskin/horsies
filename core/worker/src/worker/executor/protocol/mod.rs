//! The parent-child protocol: one codec for the worker parent, the preload
//! process and every child, Python or Rust.
//!
//! A frame is a header, JSON metadata and a raw body:
//!
//! - Header: 12 bytes, `>IQ`: the metadata length as an unsigned 32-bit
//!   number, then the body length as an unsigned 64-bit number, big-endian.
//! - Metadata: one JSON object, [`MIN_META_BYTES`] to [`MAX_META_BYTES`].
//!   Its `kind` names the frame.
//! - Body: raw bytes, at most [`MAX_BODY_BYTES`]. Task input and results
//!   travel here, so they are not escaped a second time.
//!
//! The header is checked before any buffer is allocated for its frame.
//! Nothing is pickled: each frame is built from a fixed set of fields, and a
//! field outside that set makes the frame malformed.
//!
//! Version 27 ([`PROTOCOL_VERSION`]) keeps the framing and the content of
//! version 26, and adds the child frame `deadline_moved`: the timeout of a run on
//! a shared async child was due, and its body had waited for its host, so it has
//! `left_micros` of its timeout from now on. The parent moves its clock of the run
//! and its first check of it.
//!
//! A peer of version 26 is refused at boot.
//!
//! Version 26 ([`PROTOCOL_VERSION`] before version 27) keeps the framing and the content of
//! version 25, and adds two members to `database.connection` of the init frame,
//! both with the setting of the worker:
//!
//! - `pool_idle_close`: when the pool of the child closes an idle connection,
//!   `never` or `after` a count of microseconds.
//! - `statement_log`: `info` when the child logs each statement that it runs,
//!   or `off`.
//!
//! A peer of version 25 is refused at boot.
//!
//! Version 25 ([`PROTOCOL_VERSION`] before version 26) keeps the framing and the content of
//! version 24, and adds the child frame `host_seat`: `report` is `starting`
//! when a run waits for the start of a seat of the host, and `ready` when its
//! body begins. It names the run as `attempt_call` does, by `dispatch` or by
//! `claim_generation`. The parent counts the timeout of the run from `ready`
//! on. A run that finds a ready seat sends no such frame.
//!
//! A peer of version 24 is refused at boot.
//!
//! Version 24 ([`PROTOCOL_VERSION`] before version 25) keeps the framing and the content of
//! version 23, and changes the end of a run (`end`, `returned`): the kind
//! `result`, whose body was a result envelope, is two kinds.
//!
//! - `value`: the task completed. The body is the plain stored form of the
//!   value, the header byte 0 and then its JSON text, so the parent writes the
//!   body to the database as it is.
//! - `error`: the task failed. The body is the result envelope of the error.
//!
//! The parent checks the text of a value itself: the child runs user code. A
//! text that is no user value, and an envelope that holds no error, make the
//! frame malformed.
//! A peer of version 23 is refused at boot.
//!
//! Version 23 ([`PROTOCOL_VERSION`] before version 24) keeps the framing and the content of
//! version 22, and adds:
//!
//! - The child frame `feed_written`, which has no member: a wake-up of the
//!   child committed, so the worker orders the feed soon.
//! - The init frame carries `served_app`: the tasks, the workflows, the workflow
//!   versions and the schedules that the worker serves, with a digest of each
//!   compared field, `{"kind":"of_client","definitions":[{"kind":"task",
//!   "name":..,"fields":{"timeout":..}}]}`, or `{"kind":"no_client"}` for a worker
//!   that no client serves. A child whose program serves another app
//!   answers `boot_failed` with the cause `another_app_served` and takes no
//!   work. An init frame without the member is malformed.
//!
//! A peer of version 22 is refused at boot.
//!
//! Version 22 ([`PROTOCOL_VERSION`] before version 23) keeps the framing and the content of
//! version 21, and adds:
//!
//! - The child frame `attempt_call` carries `claim_generation`: the claim
//!   generation of the run of an isolated child, and `null` for a run of a
//!   shared child, which its `dispatch` names. One isolated child can run two
//!   attempts of one task run after each other, so the parent does not take a
//!   call that the first one left behind for a call of the second. A frame that
//!   names both numbers, or none of them, is malformed.
//! - A `boot_failed` frame can carry the cause `start_hook_failed`: a start
//!   hook of the child returned an error, panicked or ran past its bound, and
//!   `detail` is its cause. The child writes its last log lines after the
//!   frame and ends itself with the exit code of a failed start hook.
//! - The init frame carries `sends_and_starts`: `allowed` or `turned_off`, the
//!   setting of the client that serves the worker. A child that runs a wake-up
//!   refuses the creating calls of its inline steps by it. An init frame
//!   without the member is malformed.
//! - A `cancel_run` frame can carry the cause `timeout`: the timeout of the
//!   run of an isolated child passed, and its body has the cancel grace of the
//!   task to stop. The parent holds that deadline, so only this frame tells the
//!   child of it. A shared child holds the deadlines of its runs itself: a
//!   frame with this cause for a run of a shared child is malformed.
//! - The frame `wake_up_code_missing` of a child: it has no code of the workflow
//!   version that a wake-up names, and ran nothing of it. The worker gives the
//!   wake-up back.
//!
//! A peer of version 21 is refused at boot.
//!
//! Version 21 ([`PROTOCOL_VERSION`] before version 22) keeps the framing of version 20.
//! `IsolatedWork::Run` carries `cancel_grace_micros`, so an isolated child
//! waits the task's declared cancel grace (or `DEFAULT_CANCEL_GRACE_MICROS`
//! when none is declared) for left work before cancelling it, matching shared
//! async children.
//!
//! Version 20 ([`PROTOCOL_VERSION`] before version 21) keeps the framing and the content of
//! version 19, and adds the run span trace id, the run span id and the
//! wake-up span id to the wake-up run frames. A peer of version 19 is refused
//! at boot.
//!
//! Version 19 keeps the framing and the content of
//! version 18, and adds the member `max_steps_per_segment` to the wake-up
//! frames `run_wake_up` and `shared_run_wake_up`: the step limit of one
//! segment of the durable function version, from its checked declaration
//! (`1` to `10,000`), or `null` for a graph. A peer of version 18 is refused
//! at boot.
//!
//! Version 18 keeps the framing and the content of
//! version 17, and carries the workflow node of a run. The run frames `run`
//! and `shared_run` and the frame `worker_ended_span` have a member
//! `workflow`: `{"kind":"not_in_workflow"}` or `{"kind":"in_workflow",
//! "workflow_id":..,"step_seq":..,"root_workflow_id":..}`. The member
//! `origin` of `worker_ended_span` is gone: `workflow` says more. The task
//! child reads the member `ended_spans` of the init frame as the handler
//! child does: it exports the span of each attempt that it ends. A peer of
//! version 17 is refused at boot.
//!
//! Version 17 ([`PROTOCOL_VERSION`] before version 18) keeps the framing and the content of
//! version 16, and adds the member `ended_spans` to the init frame: the
//! setting of the worker for the spans of the attempts that it ends,
//! `{"kind":"make_spans","endpoint":...}` or `{"kind":"no_spans"}`. The
//! handler child exports those spans to the endpoint; a task child reads
//! nothing of it. An init frame without the member is malformed. A peer of
//! version 16 is refused at boot.
//!
//! Version 16 ([`PROTOCOL_VERSION`] before version 17) keeps the framing and the content of
//! version 15, and adds one run end: `stopped_at_drain`. The body of a run
//! returned at a worker drain (it saw the stop request of the drain and left its
//! attempt unfinished), so the worker releases the begun attempt to the queue
//! with no retry used. The end is a member `end` (or `returned`) of the frames
//! `result`, `shared_result`, `body_returned`, `leftover_cancel` and
//! `leftover_stuck`, with no other member and no body. The frame reports the
//! start of the attempt, as every run whose body ran. A peer of version 15 is
//! refused at boot.
//!
//! Version 15 ([`PROTOCOL_VERSION`] before version 16) keeps the framing and the content of
//! version 14, and writes every length of time in whole microseconds. The
//! members `timeout_ms`, `cancel_grace_ms`, `remaining_ms`, `max_drain_time_ms`,
//! `max_ms`, `blocked_ms`, `wake_up_time_limit_ms`, `wake_up_time_slice_ms` and
//! `wake_up_linger_ms`, and the member `milliseconds` of the TCP user timeout,
//! are now `timeout_micros`, `cancel_grace_micros`, `remaining_micros`,
//! `max_drain_time_micros`, `max_micros`, `blocked_micros`,
//! `wake_up_time_limit_micros`, `wake_up_time_slice_micros`,
//! `wake_up_linger_micros` and `microseconds`. A member under an old name is
//! malformed. A peer of version 14 is refused at boot.
//!
//! Version 14 ([`PROTOCOL_VERSION`] before version 15) keeps the framing of version 13. The run
//! frames `run` and `shared_run` carry a new member `lineage`: the rerun epoch
//! of the task run (`null` for a run that is not a rerun), what made the task
//! run (`origin`), and what made the top of its lineage (`root_origin`, `null`
//! when the row of the top is no longer stored). The body reads them as
//! `attempt.origin()`, `attempt.root_origin()` and, with the rerun epoch, its
//! fencing token. A child of version 13 is refused at boot.
//!
//! Version 13 ([`PROTOCOL_VERSION`] before version 14) keeps the framing of version 12 and adds
//! the attempt relay: a task child opens no database connection, and the calls
//! of its attempt travel to the worker parent.
//!
//! - The child frame `attempt_call` (`call_id`, `dispatch`, `task_id` and
//!   `call_meta_bytes`): one call of the body of an attempt in the wire form
//!   of its operation. Its body holds the metadata of the call and then its
//!   value bytes. The frame carries no fact of the claim: the parent knows the
//!   worker id, the claim generation and the tree root of each run it holds.
//! - The parent frame `attempt_reply` (`call_id` and `reply`): the answer of
//!   the operation (`answered` with its metadata and value bytes, `refused`
//!   with its refusal record), or `parent_defect` when the parent could not
//!   run the call.
//!
//! A child of version 12 is refused at boot.
//!
//! Version 12 ([`PROTOCOL_VERSION`] before version 13) keeps the framing of version 11 and
//! changes what the handler child gets. The `events` frame carries feed
//! events (the contract of `perennial_core_model::events`) and no lifecycle event of the
//! worker. New frames:
//!
//! - The init frame carries `notice_forwarding`: `forwarded` for a child that
//!   commits feed events (a wake-up child) when the app has an event handler,
//!   else `not_forwarded`.
//! - The child frame `notice_events` (`count`, and the packed events of the
//!   feed in the body): the feed events that the child committed. A child
//!   with `not_forwarded` sends none.
//! - The parent frame `worker_ended_span` (the facts of the span of an
//!   attempt that the worker ended), sent to the handler child only when the
//!   app exports traces.
//!
//! A child of version 11 is refused at boot.
//!
//! Version 11 kept the framing and the content of version 10.
//!
//! Version 10 keeps the framing and the content of
//! version 9, and adds the child frame `isolated_end_path` (`task_id` and
//! `work`, no body): the body of an isolated run returned before its
//! deadline, and its end path works. The child sends the first frame at the
//! latch of the run, with `work` 0, before the end path starts; later frames
//! come with a larger `work`. A child of version 9 is refused at boot.
//!
//! Version 9 kept the framing and the content of
//! version 8, and adds the child frame `end_progress` (`dispatch`, `task_id`
//! and `work`, no body): the end path of a run whose body returned before its
//! deadline still works. `work` counts the bytes and the values that the
//! passes of the end path handled, from 0 to [`END_WORK_BOUND`]; a frame above
//! the bound is malformed. A child of version 8 is refused at boot.
//!
//! Version 8 kept the framing and the content of version 7, and renamed the
//! lease of the child: the run frames carry `run_lease` (version 7:
//! `claim_lease`), and the parent frame `run_lease`
//! (version 7: `claim_lease`) renews it. The `until` and `not_enforced`
//! forms of the lease are as before. A frame with the old tag or field is
//! malformed.
//!
//! Version 7 kept the framing and the content of version 6, and added the stop reason `START_REFUSED`: the start statement of the run failed
//! with a cause that no resend clears, and no task code ran. The worker
//! charges the attempt `START_REFUSED` under the retry policy of the task. A
//! shared child ends only that run and serves on; an isolated child sends
//! its result frame with `child: ends_itself` and then ends itself with
//! exit code 1.
//!
//! Version 6 kept the framing and the content of version 5, and added the
//! run lease of the child ([`RunLease`]):
//!
//! - The run frames (`run`, `shared_run`) carry `run_lease`: `until` with
//!   `remaining_micros` (0 to [`MAX_RUN_LEASE_MICROS`]), or `not_enforced`.
//! - The parent frame `run_lease` (`lease`, no body) renews the lease of
//!   every run that the child holds. A child handles it on the thread that
//!   reads the socket, so a busy serve loop does not delay it.
//! - A child whose lease ends while it holds a run ends its process with
//!   [`RUN_LEASE_ENDED_EXIT_CODE`]. A child with no run ignores the lease.
//!
//! Version 5 kept the framing and the content of version 4, and gave `cancel_run` its `cause`: `operator` (an operator
//! cancelled the task) or `claim_lost` (the claim of the run is lost, and the
//! worker stops it). The child gives the cause to the task code; every other
//! rule of the cancel stays.
//!
//! Version 4 kept the framing and the content of version 3, and added the
//! operator cancel of a run:
//!
//! - The parent frame `cancel_run` with its `target`: `isolated` with the
//!   `task_id`, or `shared` with the `dispatch` and the `task_id`. The
//!   cancel statement left a stop request on the entry of the attempt; the
//!   child gives the cancel to the task code. A
//!   `cancel_run` for a run that the child does not run is ignored: the end
//!   of the run and the cancel can cross.
//! - The child frame `cancel_fired` (`dispatch`, `task_id`): a shared child
//!   applied the cancel to the run, once per run.
//! - The seat end `cancelled` with `body` (`ran` or `not_started`) in
//!   `shared_result`, after `cancel_fired`. It reports the start.
//! - The child frame `run_cancelled` (`task_id`, `body`, `started_at`,
//!   `rss_mb`, `task_loop`, `child`): an isolated run that was cancelled
//!   ended, in place of `result`. Its `task_loop` is `none`, `empty`, or
//!   `held` with the count and the names of the work that the body left.
//!
//! Version 3 kept the framing and the content of version 2, and added:
//!
//! - The run frames (`run`, `shared_run`) carry `trace`: the trace carrier
//!   that the send stored on the task row (`carrier` with its text, one JSON
//!   object of texts), or `no_carrier`.
//! - The run frames carry the queue and the attempt of the run, for the
//!   attempt span and the log records of the child: `queue_name` and
//!   `attempt` (the retry count of the row plus 1, from 1).
//! - The frames that end a run carry `started_at`, the time that the start
//!   write returned to the child. `result` and `shared_result` carry
//!   `reported` with the time, or `not_reported` for a run that stopped
//!   before running; `body_returned`, `leftover_cancel` and
//!   `leftover_stuck` carry the time, since the body ran.
//! - The child kind `handler` in the init frame: a child that runs the
//!   event handlers of the app and no task.
//! - The parent frame `events`: a batch of lifecycle events for a handler
//!   child. The body is the JSON array of their wire forms
//!   ([`EventBatch`]).
//! - The child frame `handler_stats`: the cumulative error and drop counts
//!   of each event handler of a handler child, and its RSS.
//!
//! Version 2 kept the framing of version 1 and changed the content:
//!
//! - The run frames carry the one `input` value as the whole body, in place
//!   of the `args` and `kwargs` texts and their two size fields.
//! - The claim generation (`claimed_at`) is required RFC 3339 text.
//! - The isolated run frame carries `work`: `run`, or the `refusal` of the
//!   stored options. The parent holds the deadline of an isolated task.
//! - The end of a run is closed: `result` (the envelope in the body),
//!   `stopped_before_running` with a named reason, or `worker_failure` with
//!   a detail. Version 1 sent `ok` and one free text field for both a
//!   reason and a detail.
//! - The init frame names the child program (`python` with the import
//!   facts, or `rust`), a closed log level, and no driver option map: the
//!   connection settings of the parent's config are the typed `connection`
//!   (TCP keepalives, TCP user timeout, and the server sessions of the URL).
//! - `init` and `ready` carry `protocol`. Each side compares it before any
//!   other field, so a mismatch is named, not read as a bad frame.
//! - The result frames (`result`, `shared_result`) carry `child`:
//!   `serves_on`, or `ends_itself` when the core of the child stopped and
//!   the child ends itself once the frame is written. The parent sends no
//!   run to a child that ends itself.
//!
//! This module does no I/O. [`FrameReader`] holds the read buffer of one
//! channel; everything else is pure.

mod attempt_frames;

mod child_frames;
mod event_batch;
mod exit_codes;
mod header;
mod lineage_frame;
mod metadata;
mod notice_frames;
mod parent_frames;
mod preload_frames;
mod reader;
pub mod run_workflow;
mod timing;

#[cfg(test)]
mod logged_step_tests;
#[cfg(test)]
mod tests;

pub use attempt_frames::{
    AttemptCallFrame, AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame,
    CallMetaRefused, CallNotFramed, ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};
pub use child_frames::{
    decode_child_frame, encode_child_frame, BodyEnd, BodyReturnedFrame, BootFailedFrame,
    CancelledBody, CancelledLoop, ChildFrame, ChildFrameRefusal, DeadlineMovedFrame,
    EndProgressFrame, HandlerCounts, HandlerCountsInvalid, HandlerCountsList, HandlerStatsFrame,
    HostSeatFrame, IsolatedEndPathFrame, LeftWorkEnd, LeftWorkEndedFrame, LeftWorkStuckFrame,
    LeftoverCancelFrame, LeftoverStuckFrame, LoopBlockedFrame, LoopCulprit, NoLeftWork, ReadyFrame,
    ReportedBootCause, ResultFrame, RunCancelledFrame, RunEnd, RunRef, RunStuckFrame, SeatEnd,
    SharedResultFrame, TimeLeftMicros, WakeUpCodeMissingFrame, WakeUpEndNotWrittenFrame,
};
pub use event_batch::{EventBatch, EventCountOutOfBounds, WireEvent, WireEventRefusal};
pub use exit_codes::{
    ChildExitCode, DefectExit, BAD_ARGUMENTS_EXIT_CODE, BAD_PARENT_FRAME_EXIT_CODE,
    BOOT_FAILED_EXIT_CODE, CHILD_HOOK_FAILED_EXIT_CODE, CORE_STOPPED_EXIT_CODE,
    DEFECT_BEFORE_ANY_BODY_EXIT_CODE, ENGINE_PANICKED_EXIT_CODE, MEMORY_LIMIT_EXIT_CODE,
    PARENT_GONE_EXIT_CODE, PROTOCOL_MISMATCH_EXIT_CODE, REPARENT_FAILED_EXIT_CODE,
    RUN_LEASE_ENDED_EXIT_CODE, SEAT_LOST_EXIT_CODE, STOPPED_WITH_EXECUTOR_THREADS_EXIT_CODE,
};
pub use header::{
    parse_header, BodySlices, EncodedFrame, FrameBody, FrameEncodeError, FrameOverBound,
    FrameSizes, HEADER_BYTES, MIN_META_BYTES,
};
pub use metadata::{ExpectedType, MalformedFrame, ProtocolMismatch, ReceivedProtocol};
pub use notice_frames::{
    NoticeBatch, NoticeCountOutOfBounds, NoticeForwarding, StoredNoticeCountRefused,
    WorkerEndedSpanFrame,
};
pub(crate) use parent_frames::is_carrier_object;
pub use parent_frames::{
    decode_parent_frame, encode_parent_frame, encode_waited_parent_frame, CancelRunCause,
    CancelTarget, ChildConnection, ChildDatabaseInit, ChildKind, ChildLogLevel, ChildPool,
    ChildProgram, DatabaseUrl, EventsFrame, InitFrame, IsolatedChild, IsolatedWork, ParentFrame,
    ParentFrameRefusal, PythonProgram, RunFrame, RunLease, ServerSessions, SharedAsyncChild,
    SharedRunFrame, SharedThreadChild, SharedWork, StartHookLimit, StoredOptionsRefusal,
    WakeUpFrame,
};
pub use perennial_core_durable::host::running_body::end_path::EndWork;
pub use perennial_core_durable::host::running_body::end_path::END_WORK_BOUND;
pub use perennial_core_durable::host::running_body::end_path::END_WORK_PER_BYTE;
pub use perennial_core_durable::host::running_body::host_seat::HostSeatReport;
pub use perennial_core_durable::host::running_body::host_seat::HOST_SEAT_START_BOUND;
pub use perennial_core_durable::host::running_body::wake_up_report::WakeUpCancelCause;
pub use perennial_core_durable::host::running_body::wake_up_report::{
    ChildAfterFrame, WakeUpEndedFrame, WakeUpPhase, WakeUpStuckFrame,
};
pub use perennial_core_model::core::body_in_process::{
    body_in_process, note_a_body_began, BodyInProcess,
};
pub use perennial_core_model::core::boot_failure::ShortageErrno;
pub use perennial_core_model::core::bounded_values::MAX_BODY_BYTES;
pub use perennial_core_model::core::bounded_values::{BoundedCount, BoundedText, TextOverBound};
pub use perennial_core_model::core::child_start::MemoryLimit;
pub use perennial_core_model::core::child_start::{
    AsyncSeats, ThreadSeats, MAX_SEATS_PER_SHARED_ASYNC_CHILD, MAX_SEATS_PER_SHARED_THREAD_CHILD,
};
pub use perennial_core_model::core::config::child_sizing::ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER;
pub use perennial_core_model::core::frame_bounds::{
    CancelGraceMicros, DatabaseStepConnections, ExecutorThreads, MaxDrainTimeMicros, PoolMaxSize,
    PoolMinSize, RunLeaseMicros, StartHookMicros, StoredValueLimitBytes, TaskTimeoutMicros,
    MAX_BOOT_DETAIL_CHARS, MAX_BOOT_ERROR_NAME_CHARS, MAX_CHILD_POOL_CONNECTIONS,
    MAX_EVENTS_PER_FRAME, MAX_EVENT_HANDLERS, MAX_EVENT_WIRE_BYTES, MAX_EXECUTOR_THREADS,
    MAX_FAILURE_DETAIL_CHARS, MAX_HANDLER_NAME_CHARS, MAX_PRELOAD_REASON_CHARS,
    MAX_REFUSAL_REASON_CHARS, MAX_RUN_LEASE_MICROS,
};
pub use perennial_core_model::core::frame_values::{
    BootDetail, BootErrorName, FailureDetail, HandlerName, HeldValue, PreloadReason, ProcessId,
    RefusalReason, ReportedError, ReportedResult, ReportedValue, TaskInputText,
};
pub use perennial_core_model::core::reported_work::STUCK_REPORT_DELAY;
pub use perennial_core_model::core::reported_work::{
    BlockedWhere, DispatchNumber, LeftoverName, LoopHoldsTasks, NameCountMismatch, RssMb,
    RssReading, StuckWork, StuckWorkInvalid,
};
pub use perennial_core_model::core::reported_work::{
    MAX_BLOCKED_WHERE_CHARS, MAX_LEFTOVER_NAME_CHARS, MAX_LEFTOVER_TASK_NAMES,
};
pub use perennial_core_model::core::task::retry::{
    MAX_CANCEL_GRACE_MICROS, MIN_CANCEL_GRACE_MICROS,
};
pub use perennial_core_operations::operations::wire::frame_bounds::MAX_META_BYTES;
pub use perennial_core_operations::operations::wire::frame_bounds::{
    ATTEMPT_CALL_BODY_MAXIMUM, ATTEMPT_CALL_META_MAXIMUM,
};
pub use preload_frames::{
    decode_preload_frame, encode_preload_frame, PreloadFrame, SPAWN_REQUEST_BYTE,
};
pub use reader::{
    next_step, plan_read, FrameReader, FrameStep, RawFrame, ReadPlan, DIRECT_BODY_BYTES,
    FRAME_READ_BUFFER_BYTES, READ_BUFFER_BOUND,
};
pub use run_workflow::RunWorkflow;
pub use timing::{END_PROGRESS_INTERVAL, LOOP_BLOCK_LIMIT, STOOD_STILL_AFTER};

/// The version of the frame content. `init` and `ready` carry it; a child
/// or a parent that reads another number stops with a named mismatch.
pub const PROTOCOL_VERSION: u32 = 27;
