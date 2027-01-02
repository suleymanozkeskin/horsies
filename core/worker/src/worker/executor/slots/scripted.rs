//! Scripted children for the tests of the slots: bash programs that
//! read each parent frame by its length and write child frames with
//! `printf`. The spawner appends the socket descriptor and the worker pid,
//! so a script reads the descriptor as `$0`.
//!
//! Every read takes exactly the bytes it names and no byte after them, on
//! every platform: [`read_bytes`] reads one byte per `read`, and
//! [`drop_bytes`] asks for at most the bytes still owed in each `read`.
//! `head -c` is not used: BSD `head` (macOS) reads a full stdio buffer from
//! the socket and drops what it does not write, so the rest of the frame,
//! and any frame after it, is lost to the next read.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]

use perennial_core_model::model_test_support::test_dir::TestDir;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use tokio::sync::oneshot;
use uuid::Uuid;

use super::board::{ChildLayout, DrainingChild, PoolBoard, SlotPhase};
use super::dispatch::{AttemptEnd, ClaimedTask, RetryFacts};
use super::pool::{IsolatedPool, IsolatedPoolConfig, Submitted, TaskLimit};
use super::route::{IsolatedCancelStop, IsolatedDeadline};
use super::shared::{SharedPool, SharedPoolConfig};
use crate::worker::cancel_router::LiveDispatches;
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::RunWorkflow;
use crate::worker::executor::protocol::{
    encode_child_frame, encode_parent_frame, BodyEnd, BootDetail, BootErrorName, BootFailedFrame,
    CancelGraceMicros, CancelledBody, CancelledLoop, ChildFrame, ChildKind, ChildLogLevel,
    ChildPool, ChildProgram, ExecutorThreads, InitFrame, IsolatedChild, IsolatedWork,
    LeftoverCancelFrame, LeftoverStuckFrame, LoopBlockedFrame, LoopCulprit, NoLeftWork,
    ParentFrame, PoolMaxSize, PoolMinSize, ProcessId, ReadyFrame, ReportedBootCause,
    ReportedResult, ResultFrame, RunCancelledFrame, RunEnd, RunFrame, RunRef, RunStuckFrame,
    SeatEnd, SharedAsyncChild, SharedResultFrame, SharedThreadChild, SharedWork, TaskInputText,
    TaskTimeoutMicros, WakeUpFrame, HEADER_BYTES,
};
use crate::worker::executor::supervisor::{
    ChildChannel, MailboxBound, Spawner, CHILD_KILL_WAIT, SOCKET_BUFFER_BYTES,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::boot_failure::ShortageErrno;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::child_start::{AsyncSeats, ThreadSeats};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::reported_work::{
    BlockedWhere, DispatchNumber, LeftoverName, RssReading, StuckWork,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::retry::read_stored_options;

/// The `max_drain_time` of every scripted shared child: longer than every
/// wait of the tests of the slot rules, so only a test that names its own
/// drain time sees the drain kill.
pub(crate) const SCRIPTED_MAX_DRAIN_TIME_MICROS: u64 = 120_000_000;

/// The worker id of every scripted pool and run frame.
pub(super) const WORKER_ID: i32 = 1;
/// The longest wait of a test for the answer of one task.
pub(super) const ANSWER_WAIT: Duration = Duration::from_secs(60);
/// The longest wait of a test for a state of the board.
pub(crate) const STATE_WAIT: Duration = Duration::from_secs(30);
/// The bound of the spawner stop at the end of a test.
pub(crate) const SPAWNER_STOP_WAIT: Duration = Duration::from_secs(10);
/// The most creates that one child tries for its ticket (see [`ticket`]).
/// Every try counts: a ticket that exists and a failed create. No test
/// boots this many children, so only a child whose create keeps failing
/// reaches it.
const TICKET_ATTEMPTS: u32 = 64;
/// The exit code of a child that took no ticket in [`TICKET_ATTEMPTS`]
/// tries. No other scripted child and no exit code of the child protocol
/// uses it.
const NO_TICKET_EXIT_CODE: i32 = 97;

/// The claim generation of every scripted task.
pub(super) fn claimed_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0).unwrap()
}

/// The start that every scripted frame that ends a run reports: the time
/// that the start write returned to the child.
pub(super) fn started_at() -> DateTime<Utc> {
    DateTime::<Utc>::UNIX_EPOCH
}

/// A claimed task with id `number`. Every id has the same length, so the
/// run frames of two scripted tasks have the same length.
pub(super) fn task(number: u128, execution: ExecutionMode) -> ClaimedTask {
    ClaimedTask {
        task_id: Uuid::from_u128(number),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::from_u128(
            number,
        )),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        operation_chain_root: Uuid::from_u128(number),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        task_name: "app.tasks.scripted".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: claimed_at(),
        claim_generation: 1,
        begun_at: started_at(),
        retention_class_id: 1,
        origin: 1,
        execution,
        workflow: RunWorkflow::NotInWorkflow,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 0,
        },
        options: read_stored_options(Some("{}")),
        trace: perennial_core_model::events::RunTrace::NoCarrier,
        trace_id: perennial_core_model::core::trace_carrier::StoredTraceId::NoTraceId,
    }
}

/// A claimed task with id `number`, for the tests of other modules.
pub(crate) fn claimed_task_for_tests(number: u128, execution: ExecutionMode) -> ClaimedTask {
    task(number, execution)
}

/// The input of every scripted task.
pub(super) fn input() -> TaskInputText {
    TaskInputText::new("{}".to_owned())
}

pub(super) fn timeout_micros(milliseconds: u64) -> TaskTimeoutMicros {
    TaskTimeoutMicros::new(milliseconds).unwrap()
}

// ---------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------

/// `printf` text that writes `bytes`: one octal escape per byte.
pub(super) fn printf_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:03o}")).collect()
}

fn child_frames_text(frames: &[ChildFrame]) -> String {
    frames
        .iter()
        .map(|frame| printf_bytes(&encode_child_frame(frame).unwrap().to_bytes()))
        .collect()
}

/// The bytes of `frame` on the socket.
pub(super) fn parent_frame_len(frame: &ParentFrame) -> usize {
    encode_parent_frame(frame).unwrap().to_bytes().len()
}

fn child_pool() -> ChildPool {
    ChildPool {
        min_size: PoolMinSize::new(0).unwrap(),
        max_size: PoolMaxSize::new(2).unwrap(),
        check: true,
    }
}

fn init_of(child_kind: ChildKind) -> InitFrame {
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-scripted-child".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind,
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    }
}

pub(super) fn isolated_init() -> InitFrame {
    init_of(ChildKind::Isolated(IsolatedChild { pool: child_pool() }))
}

pub(super) fn shared_async_init(seats: u64) -> InitFrame {
    init_of(ChildKind::SharedAsync(SharedAsyncChild {
        seats: AsyncSeats::new(seats).unwrap(),
        pool: child_pool(),
        executor_threads: ExecutorThreads::new(2).unwrap(),
        max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(
            SCRIPTED_MAX_DRAIN_TIME_MICROS,
        )
        .expect("a drain time"),
        database_step_connections: crate::worker::executor::protocol::DatabaseStepConnections::new(
            0,
        )
        .expect("0 is a database step pool size"),
    }))
}

pub(super) fn shared_thread_init(seats: u64) -> InitFrame {
    init_of(ChildKind::SharedThread(SharedThreadChild {
        seats: ThreadSeats::new(seats).unwrap(),
        pool: child_pool(),
        max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(
            SCRIPTED_MAX_DRAIN_TIME_MICROS,
        )
        .expect("a drain time"),
        database_step_connections: crate::worker::executor::protocol::DatabaseStepConnections::new(
            0,
        )
        .expect("0 is a database step pool size"),
        recycle_above: MemoryLimit::Off,
    }))
}

/// The run frame that an isolated pool sends for `task`.
pub(super) fn run_frame(task: &ClaimedTask) -> ParentFrame {
    ParentFrame::Run {
        run: RunFrame {
            task_id: task.task_id,
            task_name: task.task_name.clone(),
            queue_name: perennial_core_model::events::QueueName::cut(&task.queue_name),
            attempt: task.retry.attempt(),
            max_retries: task.retry.max_retries_allowed(),
            worker_id: WORKER_ID,
            claim_generation: task.claim_generation,
            begun_at: task.begun_at,
            retention_class_id: task.retention_class_id,
            tree_root: task.tree_root.uuid(),
            operation_chain_root: task.operation_chain_root,
            lineage: task.lineage.clone(),
            origin: task.origin,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            input: input(),
            trace: perennial_core_model::events::RunTrace::NoCarrier,
        },
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    }
}

/// The begun wake-up of the workflow run `run`, of claim generation 3 and a
/// time limit that no test reaches.
pub(super) fn wake_up_frame(run: u128) -> WakeUpFrame {
    WakeUpFrame {
        workflow_run_id: Uuid::from_u128(run),
        retention_class_id: 2,
        workflow_version_id: 11,
        pending_version_id: None,
        workflow_name: "app.flows.order".to_owned(),
        workflow_version: 1,
        form: WorkflowForm::DurableFunction,
        max_steps_per_segment: Some(
            perennial_core_model::core::declarations::TEST_DURABLE_SEGMENT_STEPS,
        ),
        run_state: WorkflowRunState::Active,
        wake_up_placement: 1,
        wake_up_crash_count: 0,
        wake_up_suspect_count: 0,
        deadline: None,
        end_window_ends_at: None,
        had_older_running_defect: false,
        worker_id: 5,
        claim_generation: 3,
        began_at: Utc::now(),
        wake_up_time_limit_micros: 30_000_000,
        wake_up_time_slice_micros: 10_000_000,
        wake_up_linger_micros: 2_000_000,
        cancel_grace_micros: 1_000_000,
        wake_up_crash_limit: 3,
        trace: perennial_core_model::events::RunTrace::NoCarrier,
        run_trace_id: Uuid::from_u128(0x33),
        run_span_id: 11,
        wake_up_span_id: 12,
    }
}

/// The run of `task` as a shared pool numbers it.
pub(super) fn run_ref(task: &ClaimedTask, dispatch: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(dispatch).unwrap(),
        task_id: task.task_id,
    }
}

/// The result envelope of a task that returned `value`, in the stored form
/// of a task result (`core/task/result.rs`).
pub(super) fn ok_envelope(value: u32) -> ReportedResult {
    ReportedResult::of_envelope_text(format!(
        r#"{{"__h_task_result__":true,"ok":{value},"err":null}}"#
    ))
}

/// The result frame of an isolated `task` that left no work.
pub(super) fn result_frame(task: &ClaimedTask, value: u32) -> ChildFrame {
    ChildFrame::Result(ResultFrame {
        task_id: task.task_id,
        end: RunEnd::Result(ok_envelope(value)),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss: RssReading::Unreadable,
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    })
}

/// The end that the pool answers for [`result_frame`] and
/// [`shared_result`]: the result, with the start that the frame reports.
pub(super) fn reported(value: u32) -> AttemptEnd {
    AttemptEnd::Result {
        result: ok_envelope(value),
        start: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
    }
}

/// The result frame of a shared run that finished.
/// The seat end of each occupant of `exit` by the classification of the
/// worker ([`crate::worker::probation::classify_child_exit`]), each
/// occupant a first attempt of one with no suspect count.
pub(crate) fn seat_ends_of(
    exit: &super::child_exit::ChildExitReport,
) -> std::collections::HashMap<Uuid, perennial_core_model::catalog::SeatEndCode> {
    let facts: Vec<crate::worker::probation::ChildOccupantFacts> = exit
        .occupants
        .iter()
        .map(|occupant| crate::worker::probation::ChildOccupantFacts {
            task_run_id: occupant.task_run_id,
            task_name_id: 1,
            task_name: "app.tasks.scripted".to_owned(),
            attempt: 1,
            max_attempts: 1,
            current_suspect_count: 0,
            stuck: occupant.stuck,
            is_stop_requested: occupant.is_stop_requested,
            own_timeout_passed: occupant.own_timeout_passed,
        })
        .collect();
    crate::worker::probation::classify_child_exit(
        exit.execution_mode,
        exit.occupants_done,
        exit.trigger,
        &facts,
    )
    .verdicts
    .into_iter()
    .map(|verdict| (verdict.task_run_id, verdict.seat_end))
    .collect()
}

/// The seat end of the occupant that `end`, an end with the exit of its
/// child, names.
pub(crate) fn own_seat_end(end: &AttemptEnd) -> perennial_core_model::catalog::SeatEndCode {
    let AttemptEnd::LostWithChild(share) = end else {
        panic!("expected the exit of a child, got {end:?}");
    };
    seat_ends_of(share.exit())[&share.task_run_id()]
}

/// The seat end of `task` in the exit of its child that `end` names.
pub(crate) fn seat_end_of(
    end: &AttemptEnd,
    task: &ClaimedTask,
) -> perennial_core_model::catalog::SeatEndCode {
    let (exit, _) = exit_of(end, task);
    seat_ends_of(&exit)[&task.task_id]
}

/// The exit report of `end`, an end with the exit of its child, and the
/// occupant of `task` in it.
///
/// Panics: `end` is another end, or the report has no occupant of `task`
/// (a defect of the test or of the slot).
pub(crate) fn exit_of(
    end: &AttemptEnd,
    task: &ClaimedTask,
) -> (
    Arc<super::child_exit::ChildExitReport>,
    super::child_exit::SlotOccupant,
) {
    let AttemptEnd::LostWithChild(share) = end else {
        panic!(
            "expected the exit of the child of {}, got {end:?}",
            task.task_id
        );
    };
    assert_eq!(share.task_run_id(), task.task_id);
    let occupant = share
        .exit()
        .occupants
        .iter()
        .find(|occupant| occupant.task_run_id == task.task_id)
        .copied()
        .unwrap_or_else(|| panic!("the exit names no occupant {}", task.task_id));
    (Arc::clone(share.exit()), occupant)
}

pub(super) fn shared_result(run: RunRef, value: u32) -> ChildFrame {
    shared_result_with_rss(run, value, RssReading::Unreadable)
}

pub(super) fn shared_result_with_rss(run: RunRef, value: u32, rss: RssReading) -> ChildFrame {
    ChildFrame::SharedResult(SharedResultFrame {
        run,
        end: SeatEnd::Finished(RunEnd::Result(ok_envelope(value))),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss,
        child: ChildAfterFrame::ServesOn,
    })
}

/// The child applied the operator cancel to the shared run.
pub(super) fn cancel_fired(run: RunRef) -> ChildFrame {
    ChildFrame::CancelFired(run)
}

/// A shared run that an operator cancelled ended; its body ran or not.
pub(super) fn shared_cancelled(run: RunRef, body: CancelledBody) -> ChildFrame {
    ChildFrame::SharedResult(SharedResultFrame {
        run,
        end: SeatEnd::Cancelled(body),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    })
}

/// An isolated `task` that an operator cancelled ended, with `task_loop`.
pub(super) fn run_cancelled(
    task: &ClaimedTask,
    body: CancelledBody,
    task_loop: CancelledLoop,
) -> ChildFrame {
    ChildFrame::RunCancelled(RunCancelledFrame {
        task_id: task.task_id,
        body,
        started_at: started_at(),
        rss: RssReading::Unreadable,
        task_loop,
        child: ChildAfterFrame::ServesOn,
    })
}

/// The run ended at its deadline in its child.
pub(super) fn shared_timed_out(run: RunRef) -> ChildFrame {
    ChildFrame::SharedResult(SharedResultFrame {
        run,
        end: SeatEnd::TimedOut,
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started_at(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    })
}

fn stuck_work() -> StuckWork {
    StuckWork::new(1, 0, vec![LeftoverName::cut("app.tasks.scripted")]).unwrap()
}

pub(super) fn run_stuck(run: RunRef) -> ChildFrame {
    ChildFrame::RunStuck(RunStuckFrame {
        run,
        work: stuck_work(),
    })
}

/// The body of the run returned `value`; work it left is cancelled in
/// rounds.
pub(super) fn leftover_cancel(run: RunRef, value: u32) -> ChildFrame {
    ChildFrame::LeftoverCancel(LeftoverCancelFrame {
        run,
        returned: BodyEnd::Result(ok_envelope(value)),
        started_at: started_at(),
    })
}

pub(super) fn leftover_stuck(run: RunRef, value: u32) -> ChildFrame {
    ChildFrame::LeftoverStuck(LeftoverStuckFrame {
        run,
        work: stuck_work(),
        returned: BodyEnd::Result(ok_envelope(value)),
        started_at: started_at(),
    })
}

/// The loop of the child did not turn; `culprit` held it.
pub(super) fn loop_blocked(culprit: LoopCulprit) -> ChildFrame {
    ChildFrame::LoopBlocked(LoopBlockedFrame {
        culprit,
        blocked_micros: 5_100_000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    })
}

pub(super) fn async_work(timeout: u64, grace: u64) -> SharedWork {
    SharedWork::AsyncTask {
        timeout_micros: timeout_micros(timeout),
        cancel_grace_micros: CancelGraceMicros::new(grace).unwrap(),
    }
}

pub(super) fn thread_work(timeout: u64) -> SharedWork {
    SharedWork::ThreadTask {
        timeout_micros: timeout_micros(timeout),
    }
}

/// Queue `task` on a shared pool.
pub(super) fn submit_shared(
    pool: &SharedPool,
    task: &ClaimedTask,
    work: SharedWork,
) -> oneshot::Receiver<AttemptEnd> {
    queued(pool.submit(task, input(), work))
}

/// Write `frames` to the parent from a background shell after `seconds`,
/// so the child reads its next frame meanwhile.
pub(super) fn send_later(seconds: &str, frames: &[ChildFrame]) -> String {
    format!("( sleep {seconds}; {}) & ", send(frames))
}

// ---------------------------------------------------------------------------
// Script steps
// ---------------------------------------------------------------------------

/// The byte count of one read of a script.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ScriptCount<'a> {
    /// A count known when the script is built.
    Known(usize),
    /// The shell variable of this name holds the count when the step runs.
    Variable(&'a str),
}

impl ScriptCount<'_> {
    fn shell_word(self) -> String {
        match self {
            Self::Known(count) => count.to_string(),
            Self::Variable(name) => format!(r#""${name}""#),
        }
    }
}

/// Shell text that writes the next `count` bytes of the socket to its
/// standard output, for a command substitution. `dd` with one-byte blocks
/// reads one byte per `read`, so it never takes a byte past `count`. One
/// `read` per byte: for headers and metadata, not for large bodies.
pub(crate) fn read_bytes(count: ScriptCount<'_>) -> String {
    format!(r#"dd bs=1 count={} <&"$0" 2>/dev/null"#, count.shell_word())
}

/// Shell step that drops the next `count` bytes of the socket. Each `dd`
/// makes one `read` of at most the bytes still owed (`$left`) and the loop
/// subtracts what it got, so a short read is read again and no byte past
/// `count` is taken. The end of the stream ends the loop early, as `head -c`
/// ends at the end of its input. Sets `$left` and `$got`.
pub(super) fn drop_bytes(count: ScriptCount<'_>) -> String {
    format!(
        r#"left={}; while [ "$left" -gt 0 ]; do got=$(( $(dd bs="$left" count=1 <&"$0" 2>/dev/null | wc -c) )); [ "$got" -gt 0 ] || break; left=$(( left - got )); done; "#,
        count.shell_word()
    )
}

/// Read one parent frame and drop it.
pub(super) fn take(frame: &ParentFrame) -> String {
    drop_bytes(ScriptCount::Known(parent_frame_len(frame)))
}

/// Write `frames` to the parent.
pub(crate) fn send(frames: &[ChildFrame]) -> String {
    format!(r#"printf '{}' >&"$0"; "#, child_frames_text(frames))
}

/// Read the init frame by its header and drop it. A slot sends the init
/// frame of its pool with the process name of the slot
/// (`booting::init_for_slot`), so the length of the frame depends on the
/// slot.
pub(crate) fn take_init() -> String {
    read_frame()
}

/// Read the init frame that a slot sends for `_template`, by its header, and
/// answer ready.
pub(super) fn boot(_template: &InitFrame) -> String {
    let ready = ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(1).unwrap(),
        rss: RssReading::Unreadable,
    });
    format!("{}{}", take_init(), send(&[ready]))
}

/// A step of a child script: start a process in a session of its own (`perl`,
/// `POSIX::setsid`) that keeps the child's socket open, so the end of the
/// child does not end the stream. It is the parent's view of a child whose
/// helper lives on, and of a child that stays in the kernel. The step ends
/// once that process runs. The process ends once `free` exists in `dir`, after
/// 30 s at the latest.
pub(super) fn keep_socket_open(dir: &TestDir) -> String {
    let keeper = dir.file("keeper.sh");
    let keep_until_free = format!(
        r#"touch "$1"; n=0; while [ ! -e "{free}" ] && [ $n -lt 600 ]; do sleep 0.05; n=$((n + 1)); done"#,
        free = dir.file("free"),
    );
    std::fs::write(&keeper, keep_until_free).unwrap();
    format!(
        r#"kept="{kept}-$$"; ( exec perl -MPOSIX -e 'defined POSIX::setsid() or die "setsid: $!"; exec @ARGV or die "exec: $!"' {shell} "{keeper}" "$kept" ) & while [ ! -e "$kept" ]; do sleep 0.05; done; "#,
        kept = dir.file("kept"),
        shell = perennial_core_store::test_support::SCRIPT_SHELL,
    )
}

/// Read the stop frame and exit 0.
pub(super) fn exit_at_stop() -> String {
    format!("{}exit 0", take(&ParentFrame::Stop))
}

/// Read the next parent frame of any kind: its header, then its metadata
/// into `$meta`, then its body. Exit 0 when it is the stop frame.
pub(crate) fn read_frame() -> String {
    let stop_meta = encode_parent_frame(&ParentFrame::Stop)
        .unwrap()
        .head()
        .len()
        - HEADER_BYTES;
    format!(
        r#"set -- $({header} | od -An -tu1); m=$(( $1 * 16777216 + $2 * 65536 + $3 * 256 + $4 )); b=$(( $9 * 16777216 + ${{10}} * 65536 + ${{11}} * 256 + ${{12}} )); meta=$({meta}); {body}if [ "$m" -eq {stop_meta} ] && [ "$b" -eq 0 ]; then exit 0; fi; "#,
        header = read_bytes(ScriptCount::Known(HEADER_BYTES)),
        meta = read_bytes(ScriptCount::Variable("m")),
        body = drop_bytes(ScriptCount::Variable("b")),
    )
}

/// Answer `runs` run frames, each with the frames given for the task that
/// it names, then exit at the stop frame. A frame of another task, or a run
/// frame after the last, ends the child with exit code 3.
pub(super) fn answer_runs(answers: &[(&ClaimedTask, Vec<ChildFrame>)], runs: usize) -> String {
    let actions: Vec<(&ClaimedTask, String)> = answers
        .iter()
        .map(|(task, frames)| (*task, send(frames)))
        .collect();
    act_on_runs(&actions, runs)
}

/// As [`answer_runs`], with a shell action for each task in place of its
/// frames.
pub(super) fn act_on_runs(actions: &[(&ClaimedTask, String)], runs: usize) -> String {
    let wait_stop = format!(
        "while true; do {}case $meta in *worker_draining*) ;; *) break;; esac; done; exit 3",
        read_frame()
    );
    act_on_runs_then(actions, runs, &wait_stop)
}

/// As [`act_on_runs`], then `tail` in place of the wait for the stop frame.
pub(super) fn act_on_runs_then(
    actions: &[(&ClaimedTask, String)],
    runs: usize,
    tail: &str,
) -> String {
    let cases: String = actions
        .iter()
        .map(|(task, action)| format!("*{}*) {action};; ", task.task_id))
        .collect();
    let one_run = format!("{}case $meta in {cases}*) exit 3;; esac; ", read_frame());
    format!("{}{tail}", one_run.repeat(runs))
}

/// Read the init frame of any kind of child, then answer ready: one script
/// for every child of a worker, whose pools send init frames of different
/// lengths.
pub(crate) fn boot_any_kind() -> String {
    let ready = ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(1).unwrap(),
        rss: RssReading::Unreadable,
    });
    format!("{}{}", read_frame(), send(&[ready]))
}

/// A child of any kind that boots, then serves nothing: it exits at the
/// stop frame.
pub(crate) fn idle_child_of_any_kind() -> ChildCommand {
    shell(&format!("{}{}exit 3", boot_any_kind(), read_frame()))
}

/// A child of any kind that writes its pid to `pid_file`, boots, then
/// serves nothing: it exits at the stop frame.
pub fn idle_child_recording_pid(pid_file: &Path) -> ChildCommand {
    shell(&format!(
        "echo $$ > '{}'; {}{}exit 3",
        pid_file.display(),
        boot_any_kind(),
        read_frame()
    ))
}

/// A child of any kind that appends its pid to `pid_file`, then boots and
/// serves nothing, as [`idle_child_recording_pid`], while no file
/// `boot_failure` exists. A child that starts while that file exists reads its
/// init frame and ends before its ready frame, with the exit code that the
/// file holds: from the write of the file on, no replacement child boots.
pub fn idle_child_until_its_boots_fail(pid_file: &Path, boot_failure: &Path) -> ChildCommand {
    shell(&format!(
        "echo $$ >> '{pid}'; if [ -e '{failure}' ]; then {init}exit \"$(cat '{failure}')\"; fi; \
         {boot}{next}exit 3",
        pid = pid_file.display(),
        failure = boot_failure.display(),
        init = read_frame(),
        boot = boot_any_kind(),
        next = read_frame(),
    ))
}

/// The most `run_lease` frames that [`child_holding_its_first_run`] takes
/// while it holds its run. The worker sends one per covered beat pass, and
/// its beat passes are at least 1 s apart (the floor of
/// `runner_heartbeat_interval_micros`), so this bound holds a run for at least
/// 10 minutes: longer than every wait of the tests that use the child.
const HELD_RUN_LEASE_FRAMES: usize = 600;

/// The file in which [`child_holding_its_first_run`] with the pid file
/// `pid_file` writes one line per `run_lease` frame that it takes: the
/// pid file with the extension `leases`, in the same folder. Pure.
pub(crate) fn held_run_lease_log(pid_file: &Path) -> PathBuf {
    pid_file.with_extension("leases")
}

/// A child of any kind that boots, reads its first run frame, then writes
/// its pid to `pid_file` and holds the run: it answers nothing. The pid
/// file appears only once the child has the run frame, through a rename,
/// so a reader never sees a part of it.
///
/// While it holds the run, the child takes the `run_lease` frames that
/// renew the run lease of the run: one line in
/// [`held_run_lease_log`] per frame, and it holds on. It exits 0 at a stop
/// frame; 3 at any other frame, after [`HELD_RUN_LEASE_FRAMES`] lease
/// frames, or when it is killed.
pub(crate) fn child_holding_its_first_run(pid_file: &Path) -> ChildCommand {
    let partial = pid_file.with_extension("part");
    let lease_log = held_run_lease_log(pid_file);
    shell(&format!(
        "{boot}{run}echo $$ > '{partial}'; mv '{partial}' '{pid}'; \
         for n in {{1..{HELD_RUN_LEASE_FRAMES}}}; do {next}case $meta in \
         *'\"kind\":\"run_lease\"'*) echo \"$n\" >> '{lease_log}';; \
         *'\"cause\":\"worker_draining\"'*) ;; \
         *) exit 3;; esac; \
         done; exit 3",
        boot = boot_any_kind(),
        run = read_frame(),
        partial = partial.display(),
        pid = pid_file.display(),
        next = read_frame(),
        lease_log = lease_log.display(),
    ))
}

/// The most parent frames that [`child_answering_every_run`] takes: its run
/// frames and the `run_lease` frames between them. No test sends this many.
const ANSWERING_CHILD_FRAMES: usize = 600;

/// The text of the task id in the encoded frames of the scripted task 0.
const PLACEHOLDER_TASK_ID: &str = "00000000-0000-0000-0000-000000000000";

/// A child of any kind that writes its pid to `pid_file`, boots, then
/// answers each run frame with the result `value` of the task that the
/// frame names, and takes each `run_lease` frame: the child of a worker
/// that claims its tasks from the database, whose task ids a test does not
/// know before the run. It exits 0 at the stop frame; 3 at any other frame
/// or after [`ANSWERING_CHILD_FRAMES`] frames.
pub(crate) fn child_answering_every_run(pid_file: &Path, value: u32) -> ChildCommand {
    child_answering_every_run_after(pid_file, value, 0)
}

/// [`child_answering_every_run`], whose child holds each run for
/// `hold_seconds` seconds before it answers (it takes no frame meanwhile).
pub(crate) fn child_answering_every_run_after(
    pid_file: &Path,
    value: u32,
    hold_seconds: u32,
) -> ChildCommand {
    let bytes = encode_child_frame(&result_frame(&task(0, ExecutionMode::Isolated), value))
        .unwrap()
        .to_bytes();
    let at = bytes
        .windows(PLACEHOLDER_TASK_ID.len())
        .position(|window| window == PLACEHOLDER_TASK_ID.as_bytes())
        .expect("the result frame names its task id as text");
    let format = format!(
        "{}%s{}",
        printf_bytes(&bytes[..at]),
        printf_bytes(&bytes[at + PLACEHOLDER_TASK_ID.len()..])
    );
    shell(&format!(
        "echo $$ > '{pid}'; {boot}for n in {{1..{ANSWERING_CHILD_FRAMES}}}; do {next}case $meta in \
         *'\"kind\":\"run_lease\"'*) ;; \
         *'\"kind\":\"run\"'*) id=${{meta#*\\\"task_id\\\":\\\"}}; id=${{id%%\\\"*}}; sleep {hold_seconds}; \
         printf '{format}' \"$id\" >&\"$0\";; \
         *) exit 3;; esac; done; exit 3",
        pid = pid_file.display(),
        boot = boot_any_kind(),
        next = read_frame(),
    ))
}

/// The printf format of the encoded `frame` of the scripted task 0, with
/// `%s` in place of its task id. Pure.
///
/// Panics: the frame does not name the task id of task 0 as text.
fn frame_format_for_any_task(frame: &ChildFrame) -> String {
    let bytes = encode_child_frame(frame).unwrap().to_bytes();
    let at = bytes
        .windows(PLACEHOLDER_TASK_ID.len())
        .position(|window| window == PLACEHOLDER_TASK_ID.as_bytes())
        .expect("the frame names its task id as text");
    format!(
        "{}%s{}",
        printf_bytes(&bytes[..at]),
        printf_bytes(&bytes[at + PLACEHOLDER_TASK_ID.len()..])
    )
}

/// The file in which [`child_ending_its_run_at_a_cancel`] with the pid
/// file `pid_file` writes the task id of each run frame that it takes, one
/// line each: the pid file with the extension `runs`. Pure.
pub(crate) fn taken_runs_log(pid_file: &Path) -> PathBuf {
    pid_file.with_extension("runs")
}

/// The file in which [`child_ending_its_run_at_a_cancel`] with the pid
/// file `pid_file` writes the task id of each `cancel_run` frame that it
/// answered, one line each: the pid file with the extension `cancels`.
/// Pure.
pub(crate) fn answered_cancels_log(pid_file: &Path) -> PathBuf {
    pid_file.with_extension("cancels")
}

/// A child of any kind that writes its pid to `pid_file`, boots, then holds
/// each run frame that it takes (its task id goes to [`taken_runs_log`])
/// until a `cancel_run` frame comes: it answers that the run was cancelled
/// after its body ran ([`answered_cancels_log`] gets the task id), as a
/// body that stopped at its stop request. It takes each `run_lease` frame,
/// exits 0 at the stop frame, and 3 at any other frame or after
/// [`ANSWERING_CHILD_FRAMES`] frames.
pub(crate) fn child_ending_its_run_at_a_cancel(pid_file: &Path) -> ChildCommand {
    let cancelled = run_cancelled(
        &task(0, ExecutionMode::Isolated),
        CancelledBody::Ran,
        CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop),
    );
    let format = frame_format_for_any_task(&cancelled);
    shell(&format!(
        "echo $$ > '{pid}'; {boot}for n in {{1..{ANSWERING_CHILD_FRAMES}}}; do {next}case $meta in \
         *'\"kind\":\"run_lease\"'*) ;; \
         *'\"kind\":\"cancel_run\"'*) echo \"$id\" >> '{cancels}'; \
         printf '{format}' \"$id\" >&\"$0\";; \
         *'\"kind\":\"run\"'*) id=${{meta#*\\\"task_id\\\":\\\"}}; id=${{id%%\\\"*}}; \
         echo \"$id\" >> '{runs}';; \
         *) exit 3;; esac; done; exit 3",
        pid = pid_file.display(),
        boot = boot_any_kind(),
        next = read_frame(),
        runs = taken_runs_log(pid_file).display(),
        cancels = answered_cancels_log(pid_file).display(),
    ))
}

/// The file in which [`isolated_child_dying_at_its_run`] with the pid file
/// `pid_file` writes one line `<pid> <task id>` per run frame that a child
/// takes: the pid file with the extension `runs`. Pure.
pub(crate) fn runs_by_child_log(pid_file: &Path) -> PathBuf {
    pid_file.with_extension("runs")
}

/// An isolated child that appends its pid to `pid_file`, boots, then writes
/// `<pid> <task id>` to [`runs_by_child_log`] for each run frame that it
/// takes: it answers each run before its `dying_run`-th with the result 7,
/// and kills itself with `SIGKILL` at its `dying_run`-th run, while it holds
/// it. Each child of the command counts its own runs, so with `dying_run` 1
/// a child dies alone in a fresh child, and with 2 in a reused one. It takes
/// each `run_lease` frame, and exits 3 at any other frame or after
/// [`ANSWERING_CHILD_FRAMES`] frames.
pub(crate) fn isolated_child_dying_at_its_run(pid_file: &Path, dying_run: usize) -> ChildCommand {
    isolated_child_ending_at_its_run(pid_file, dying_run, RunDeath::Killed)
}

/// How a scripted child ends at the run that it dies at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunDeath {
    /// It kills itself with `SIGKILL`.
    Killed,
    /// It exits with this code, as a child that ends itself does: for example
    /// the memory limit (81) or a stop of its core (80).
    ExitsWith(i32),
}

impl RunDeath {
    /// The shell command of the end. Pure.
    fn command(self) -> String {
        match self {
            Self::Killed => "kill -9 $$".to_owned(),
            Self::ExitsWith(code) => format!("exit {code}"),
        }
    }
}

/// As [`isolated_child_dying_at_its_run`], and the child ends by `death` at
/// its `dying_run`-th run, while it holds it.
pub(crate) fn isolated_child_ending_at_its_run(
    pid_file: &Path,
    dying_run: usize,
    death: RunDeath,
) -> ChildCommand {
    shell(&format!(
        "echo $$ >> '{pid}'; {serve}",
        pid = pid_file.display(),
        serve = dying_at_run_steps(pid_file, dying_run, death),
    ))
}

/// As [`isolated_child_dying_at_its_run`], and each child from the
/// `slow_from`-th on (counted by the tickets of `tickets`) never becomes
/// ready: it becomes `sleep` (the same process, so a kill of the child
/// leaves no process behind) and exits after `not_ready_for` with no boot.
pub(crate) fn isolated_child_dying_at_its_run_or_never_ready(
    pid_file: &Path,
    dying_run: usize,
    tickets: &TestDir,
    slow_from: usize,
    not_ready_for: Duration,
) -> ChildCommand {
    shell(&format!(
        "echo $$ >> '{pid}'; {ticket}if [ \"$n\" -ge {slow_from} ]; then exec sleep {secs}; fi; {serve}",
        pid = pid_file.display(),
        ticket = ticket(tickets),
        secs = not_ready_for.as_secs(),
        serve = dying_at_run_steps(pid_file, dying_run, RunDeath::Killed),
    ))
}

/// As [`isolated_child_dying_at_its_run`], and each child from the
/// `slow_from`-th on (counted by the tickets of `tickets`) waits `ready_after`
/// before it boots: it becomes ready late, then serves as any child of the
/// command. `ready_after` counts whole seconds.
pub(crate) fn isolated_child_dying_at_its_run_or_slow_to_ready(
    pid_file: &Path,
    dying_run: usize,
    tickets: &TestDir,
    slow_from: usize,
    ready_after: Duration,
) -> ChildCommand {
    shell(&format!(
        "echo $$ >> '{pid}'; {ticket}if [ \"$n\" -ge {slow_from} ]; then sleep {secs}; fi; {serve}",
        pid = pid_file.display(),
        ticket = ticket(tickets),
        secs = ready_after.as_secs(),
        serve = dying_at_run_steps(pid_file, dying_run, RunDeath::Killed),
    ))
}

/// The steps of a child of [`isolated_child_dying_at_its_run`] after it
/// recorded its pid: the boot, then the runs, and the end by `death` at the
/// `dying_run`-th.
fn dying_at_run_steps(pid_file: &Path, dying_run: usize, death: RunDeath) -> String {
    let format = frame_format_for_any_task(&result_frame(&task(0, ExecutionMode::Isolated), 7));
    format!(
        "{boot}n=0; for f in {{1..{ANSWERING_CHILD_FRAMES}}}; do {next}case $meta in \
         *'\"kind\":\"run_lease\"'*) ;; \
         *'\"kind\":\"run\"'*) n=$((n+1)); id=${{meta#*\\\"task_id\\\":\\\"}}; id=${{id%%\\\"*}}; \
         echo \"$$ $id\" >> '{runs}'; \
         if [ \"$n\" -ge {dying_run} ]; then {death}; fi; \
         printf '{format}' \"$id\" >&\"$0\";; \
         *) exit 3;; esac; done; exit 3",
        boot = boot_any_kind(),
        next = read_frame(),
        runs = runs_by_child_log(pid_file).display(),
        death = death.command(),
    )
}

/// A shared child that appends its pid to `pid_file`, boots, takes `runs`
/// shared run frames (and each `run_lease` frame between them), then kills
/// itself with `SIGKILL` while it holds them: a shared child that dies
/// with `runs` occupants. A later child of the same command takes no run
/// and exits 0 at the stop frame; 3 at any other frame or after
/// [`ANSWERING_CHILD_FRAMES`] frames.
pub(crate) fn shared_child_dying_with_its_runs(pid_file: &Path, runs: usize) -> ChildCommand {
    shell(&format!(
        "echo $$ >> '{pid}'; {boot}n=0; for f in {{1..{ANSWERING_CHILD_FRAMES}}}; do {next}case $meta in \
         *'\"kind\":\"run_lease\"'*) ;; \
         *'\"kind\":\"shared_run\"'*) n=$((n+1)); if [ \"$n\" -ge {runs} ]; then kill -9 $$; fi;; \
         *) exit 3;; esac; done; exit 3",
        pid = pid_file.display(),
        boot = boot_any_kind(),
        next = read_frame(),
    ))
}

/// The file in which [`shared_child_with_a_stuck_run`] with the pid file
/// `pid_file` writes the task id of the run that it reports stuck: the pid
/// file with the extension `stuck`. Pure.
pub(crate) fn stuck_run_log(pid_file: &Path) -> PathBuf {
    pid_file.with_extension("stuck")
}

/// A shared async child that appends its pid to `pid_file`, boots, takes
/// two shared run frames, then reports the first run (dispatch 1) stuck
/// after its cancel rounds (`deadline_fired`, `second_cancel`, `run_stuck`;
/// its task id goes to [`stuck_run_log`]) and holds both runs, taking each
/// `run_lease` frame: a draining child with a stuck run and a neighbour
/// that has time left. A later child of the same command takes no run and
/// exits 0 at the stop frame; 3 at any other frame or after
/// [`ANSWERING_CHILD_FRAMES`] frames.
pub(crate) fn shared_child_with_a_stuck_run(pid_file: &Path) -> ChildCommand {
    let run = run_ref(&task(0, ExecutionMode::SharedAsync), 1);
    let format: String = [
        ChildFrame::DeadlineFired(run),
        ChildFrame::SecondCancel(run),
        run_stuck(run),
    ]
    .iter()
    .map(frame_format_for_any_task)
    .collect();
    shell(&format!(
        "echo $$ >> '{pid}'; {boot}n=0; for f in {{1..{ANSWERING_CHILD_FRAMES}}}; do {next}case $meta in \
         *'\"kind\":\"run_lease\"'*) ;; \
         *'\"kind\":\"shared_run\"'*) n=$((n+1)); \
         if [ \"$n\" -eq 1 ]; then id=${{meta#*\\\"task_id\\\":\\\"}}; id=${{id%%\\\"*}}; fi; \
         if [ \"$n\" -eq 2 ]; then echo \"$id\" > '{stuck}'; \
         printf '{format}' \"$id\" \"$id\" \"$id\" >&\"$0\"; fi;; \
         *) exit 3;; esac; done; exit 3",
        pid = pid_file.display(),
        boot = boot_any_kind(),
        next = read_frame(),
        stuck = stuck_run_log(pid_file).display(),
    ))
}

/// Children of any kind whose ready frame reports an RSS by boot order: the
/// n-th child to boot reports `readings[n - 1]`, a later child the last
/// reading. Each then serves nothing: it exits at the stop frame. The boot
/// order is kept in the folder `dir`, as [`ticket`] keeps it.
///
/// Panics: `readings` is empty (a defect of the test).
pub(crate) fn idle_children_reporting_rss(dir: &Path, readings: &[RssReading]) -> ChildCommand {
    let ready = |rss: RssReading| {
        send(&[ChildFrame::Ready(ReadyFrame {
            pid: ProcessId::new(1).unwrap(),
            rss,
        })])
    };
    let last = *readings.last().expect("at least one RSS reading");
    let cases: String = readings
        .iter()
        .zip(1_usize..)
        .map(|(rss, boot)| format!("{boot}) {};; ", ready(*rss)))
        .collect();
    shell(&format!(
        "{}{}case $n in {cases}*) {};; esac; {}exit 3",
        ticket_step(dir),
        read_frame(),
        ready(last),
        read_frame(),
    ))
}

/// A child of any kind whose start hook fails: it reads its init frame and
/// exits with the hook failure code (173).
pub(crate) fn hook_failing_child_of_any_kind() -> ChildCommand {
    shell(&format!("{}exit 173", read_frame()))
}

/// Boot, then serve nothing: exit at the stop frame.
pub(super) fn idle_child(init: &InitFrame) -> String {
    format!("{}{}exit 3", boot(init), read_frame())
}

/// Take a unique number from 1 up in `dir` as `$n`: the boot count of the
/// children of a test. The ticket is a file that holds the pid of the
/// child, for the report of a wait that times out ([`Shown::Tickets`]).
/// The steps are those of [`ticket_step`].
pub(crate) fn ticket(dir: &TestDir) -> String {
    ticket_step(dir.path())
}

/// Shell step that takes the lowest free ticket number from 1 up in
/// `folder` as `$n`: it creates the file `ticket-$n`, which holds `$$`.
///
/// - The create is exclusive. With `set -C` (noclobber), bash opens a file
///   that does not exist with `O_CREAT | O_EXCL`, so the kernel gives each
///   name to one child only. No external program takes part: the uutils
///   `mkdir` 0.8.0 and 0.10.0 exits 0 when a concurrent call made the
///   folder first.
/// - The create runs in a command substitution: `set -C` stays in its
///   subshell, and `$$` there is the pid of the child.
/// - A create that fails while the ticket exists moves to the next number.
/// - A create that fails for any other cause writes its error to standard
///   error (the test log), and the next try takes the same number.
/// - After [`TICKET_ATTEMPTS`] tries with no ticket, the child writes why to
///   standard error and exits with [`NO_TICKET_EXIT_CODE`]. The slot then
///   sees a child that ended before its first frame.
///
/// Sets `$n`, `$ticket_attempt` and `$ticket_error`.
fn ticket_step(folder: &Path) -> String {
    let ticket = format!("{}/ticket-$n", folder.display());
    format!(
        r#"n=1; ticket_attempt=1; while ! ticket_error=$( {{ set -C; echo $$ > "{ticket}"; }} 2>&1 ); do if [ -e "{ticket}" ]; then n=$((n + 1)); else echo "scripted child $$: create of {ticket} failed: $ticket_error" >&2; fi; if [ "$ticket_attempt" -ge {TICKET_ATTEMPTS} ]; then echo "scripted child $$: no ticket in {folder} after {TICKET_ATTEMPTS} creates, exit {NO_TICKET_EXIT_CODE}" >&2; exit {NO_TICKET_EXIT_CODE}; fi; ticket_attempt=$((ticket_attempt + 1)); done; "#,
        folder = folder.display(),
    )
}

/// The children that took a ticket.
pub(crate) fn tickets(dir: &TestDir) -> usize {
    std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("ticket-")
        })
        .count()
}

/// The boot failure frame of a child short of descriptors.
pub(super) fn short_of_descriptors() -> ChildFrame {
    boot_failed(
        ReportedBootCause::ResourceShortage(ShortageErrno::Emfile),
        "OSError",
        "[Errno 24] Too many open files",
    )
}

pub(super) fn boot_failed(cause: ReportedBootCause, error_name: &str, detail: &str) -> ChildFrame {
    ChildFrame::BootFailed(BootFailedFrame {
        cause,
        error_name: BootErrorName::cut(error_name),
        detail: BootDetail::cut(detail),
    })
}

/// Read the init frame that a slot sends for `_template`, by its header,
/// report `failure` in place of the ready frame, and exit with the
/// boot-failed code.
pub(super) fn fail_boot(_template: &InitFrame, failure: &ChildFrame) -> String {
    format!(
        "{}{}exit 75",
        take_init(),
        send(std::slice::from_ref(failure))
    )
}

pub(crate) fn shell(script: &str) -> ChildCommand {
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into()],
    }
}

// ---------------------------------------------------------------------------
// Pools
// ---------------------------------------------------------------------------

pub(super) fn layout(isolated: usize, shared_async: usize, shared_thread: usize) -> ChildLayout {
    ChildLayout {
        isolated,
        shared_async,
        shared_thread,
    }
}

pub(super) fn isolated_config(command: ChildCommand) -> IsolatedPoolConfig {
    IsolatedPoolConfig {
        command,
        init: isolated_init(),
        worker_id: WORKER_ID,
        pending_limit: NonZeroUsize::new(16).unwrap(),
        tasks_per_child: TaskLimit::Off,
        memory_per_child: MemoryLimit::Off,
        child_cpus: ChildCpus::Inherited,
        kill_wait: CHILD_KILL_WAIT,
    }
}

pub(super) fn shared_config(command: ChildCommand, init: InitFrame) -> SharedPoolConfig {
    SharedPoolConfig {
        command,
        init,
        worker_id: WORKER_ID,
        pending_limit: NonZeroUsize::new(16).unwrap(),
        tasks_per_child: TaskLimit::Off,
        memory_per_child: MemoryLimit::Off,
        child_cpus: ChildCpus::Inherited,
        kill_wait: CHILD_KILL_WAIT,
    }
}

/// An isolated pool of `slots` slots, alone on its board.
pub(super) fn start_isolated(
    spawner: &Spawner,
    slots: usize,
    config: IsolatedPoolConfig,
) -> (IsolatedPool, Arc<PoolBoard>) {
    let board = Arc::new(PoolBoard::new(layout(slots, 0, 0)));
    let pool = IsolatedPool::start(
        config,
        Arc::clone(&board),
        spawner.handle(),
        LiveDispatches::default(),
    );
    (pool, board)
}

/// A shared pool on `board`, whose layout has the pool's slots.
pub(super) fn start_shared(
    spawner: &Spawner,
    board: &Arc<PoolBoard>,
    config: SharedPoolConfig,
) -> SharedPool {
    start_shared_with_live(spawner, board, config, LiveDispatches::default())
}

/// As [`start_shared`], on the registry of held dispatches `live`, through
/// which a test routes an operator cancel.
pub(super) fn start_shared_with_live(
    spawner: &Spawner,
    board: &Arc<PoolBoard>,
    config: SharedPoolConfig,
    live: LiveDispatches,
) -> SharedPool {
    SharedPool::start(config, Arc::clone(board), spawner.handle(), live)
}

/// An isolated pool of `slots` slots, alone on its board, on the registry
/// of held dispatches `live`, through which a test routes an operator
/// cancel.
pub(super) fn start_isolated_with_live(
    spawner: &Spawner,
    slots: usize,
    config: IsolatedPoolConfig,
    live: LiveDispatches,
) -> (IsolatedPool, Arc<PoolBoard>) {
    let board = Arc::new(PoolBoard::new(layout(slots, 0, 0)));
    let pool = IsolatedPool::start(config, Arc::clone(&board), spawner.handle(), live);
    (pool, board)
}

/// The receiver of a task that the pool queued.
pub(super) fn queued(submitted: Submitted) -> oneshot::Receiver<AttemptEnd> {
    match submitted {
        Submitted::Queued(receiver) => receiver,
        Submitted::NotDispatched(cause) => panic!("the task was not dispatched: {cause}"),
    }
}

/// Queue `task` on an isolated pool.
pub(super) fn submit_isolated(
    pool: &IsolatedPool,
    task: &ClaimedTask,
    deadline: IsolatedDeadline,
) -> oneshot::Receiver<AttemptEnd> {
    queued(
        pool.submit(
            task,
            input(),
            IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .expect("default grace"),
            },
            deadline,
        ),
    )
}

/// Queue `task` on an isolated pool with a grace of 0.2 s: a child whose body
/// goes on after its deadline is killed soon.
pub(super) fn submit_isolated_with_a_short_grace(
    pool: &IsolatedPool,
    task: &ClaimedTask,
    deadline: IsolatedDeadline,
) -> oneshot::Receiver<AttemptEnd> {
    let grace = crate::worker::executor::protocol::CancelGraceMicros::new(200_000)
        .expect("a grace inside the bounds");
    let cancel_stop = IsolatedCancelStop::KillAfterGrace(grace);
    submit_isolated_with_cancel_stop(pool, task, deadline, cancel_stop)
}

/// Queue `task` on an isolated pool, with the stop of an operator cancel and
/// the grace that the route of such a task gives to its run frame.
pub(super) fn submit_isolated_with_cancel_stop(
    pool: &IsolatedPool,
    task: &ClaimedTask,
    deadline: IsolatedDeadline,
    cancel_stop: IsolatedCancelStop,
) -> oneshot::Receiver<AttemptEnd> {
    queued(pool.submit_with_cancel_stop(
        task,
        input(),
        IsolatedWork::Run {
            cancel_grace_micros: super::isolated::cancel_grace_of(cancel_stop),
        },
        deadline,
        cancel_stop,
    ))
}

/// The one answer of a task, within [`ANSWER_WAIT`].
pub(super) async fn answer_of(receiver: oneshot::Receiver<AttemptEnd>) -> AttemptEnd {
    tokio::time::timeout(ANSWER_WAIT, receiver)
        .await
        .expect("the task is answered within the test wait")
        .expect("every task gets an answer")
}

/// Poll `reached` every 10 ms until it holds; fail the test after `bound`.
/// The first line of the panic message names the wait. The next lines show
/// each item of `shown`, read at the timeout.
pub(crate) async fn until(
    what: &str,
    bound: Duration,
    shown: &[Shown<'_>],
    mut reached: impl FnMut() -> bool,
) {
    let deadline = tokio::time::Instant::now() + bound;
    while !reached() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "not reached within {bound:?}: {what}{}",
            shown_text(shown)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// One item that [`until`] shows in its panic message when its wait times
/// out.
pub(crate) enum Shown<'a> {
    /// The health of the board, the phase of each slot, and the process
    /// state of each child that a phase names.
    Board(&'a PoolBoard),
    /// The tickets in the folder (see [`ticket`]), and the process state of
    /// the child that took each ticket.
    Tickets(&'a TestDir),
    /// The process state of one child.
    Child(libc::pid_t),
}

/// The lines that [`until`] adds to its panic message: one block per item
/// of `shown`, each line after a line break. Empty when `shown` is empty.
/// It does not panic: a read that fails shows its error.
fn shown_text(shown: &[Shown<'_>]) -> String {
    shown
        .iter()
        .flat_map(|item| match item {
            Shown::Board(board) => board_lines(board),
            Shown::Tickets(dir) => ticket_lines(dir),
            Shown::Child(pid) => vec![process_line(*pid)],
        })
        .map(|line| format!("\n{line}"))
        .collect()
}

/// The health of `board`, the phase of each slot, and the process state of
/// the child that a serving or closing slot names.
fn board_lines(board: &PoolBoard) -> Vec<String> {
    let slots = board.slot_count();
    let mut lines = vec![format!("board: {slots} slots, health {:?}", board.health())];
    for index in 0..slots {
        let phase = board.phase(index);
        lines.push(format!("  slot {index}: {phase:?}"));
        match phase {
            SlotPhase::Serving { pid, .. } | SlotPhase::Closing { pid, .. } => {
                lines.push(format!("    {}", process_line(pid.as_pid_t())));
            }
            SlotPhase::NoChildNeeded
            | SlotPhase::Booting
            | SlotPhase::Retiring
            | SlotPhase::Down(_) => {}
        }
        match board.draining_child(index) {
            DrainingChild::Closing { pid, runs } => lines.push(format!(
                "    closing beside it with {runs} runs: {}",
                process_line(pid.as_pid_t())
            )),
            DrainingChild::Draining {
                pid, runs, stuck, ..
            } => lines.push(format!(
                "    draining beside it with {runs} runs and {stuck} stuck: {}",
                process_line(pid.as_pid_t())
            )),
            DrainingChild::NoChild => {}
        }
    }
    lines
}

/// The ticket count of `dir`, and for each ticket the pid that its child
/// wrote and the process state of that child.
fn ticket_lines(dir: &TestDir) -> Vec<String> {
    let folder = dir.path();
    match ticket_names(folder) {
        Ok(names) => std::iter::once(format!("tickets in {}: {}", folder.display(), names.len()))
            .chain(
                names
                    .iter()
                    .map(|name| format!("  {name}: {}", ticket_child_line(&folder.join(name)))),
            )
            .collect(),
        Err(error) => vec![format!(
            "tickets in {}: the folder was not read: {error}",
            folder.display()
        )],
    }
}

/// The names of the tickets in `folder`, in ticket order.
fn ticket_names(folder: &Path) -> std::io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.retain(|name| name.starts_with("ticket-"));
    // Every name is `ticket-<n>`: a shorter name has a smaller number.
    names.sort_by(|left, right| left.len().cmp(&right.len()).then_with(|| left.cmp(right)));
    Ok(names)
}

/// The pid in the file `ticket` and the process state of that child, or why
/// there is no pid. A ticket is empty from its create until its child
/// writes the pid.
fn ticket_child_line(ticket: &Path) -> String {
    match std::fs::read_to_string(ticket) {
        Ok(text) => match text.trim() {
            "" => "the ticket is empty: the child did not write its pid yet".to_owned(),
            pid_text => match pid_text.parse::<libc::pid_t>() {
                Ok(pid) => process_line(pid),
                Err(error) => format!("the ticket holds {text:?}: {error}"),
            },
        },
        Err(error) => format!("the ticket was not read: {error}"),
    }
}

/// The command, the state and the kernel wait of process `pid`, from
/// `/proc/<pid>/stat` and `/proc/<pid>/wchan`.
#[cfg(target_os = "linux")]
fn process_line(pid: libc::pid_t) -> String {
    let stat = match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat_fields(&stat),
        Err(error) => format!("stat not read: {error}"),
    };
    let wchan = match std::fs::read_to_string(format!("/proc/{pid}/wchan")) {
        Ok(wchan) => wchan.trim().to_owned(),
        Err(error) => format!("not read: {error}"),
    };
    format!("process {pid}: {stat}, wchan {wchan}")
}

/// The process state is in `/proc`, which this platform does not have.
#[cfg(not(target_os = "linux"))]
fn process_line(pid: libc::pid_t) -> String {
    format!("process {pid}: state not read, this platform has no /proc")
}

/// The command and the state letter of one `/proc/<pid>/stat` text:
/// `<pid> (<command>) <state> ...`. The command can hold `) `, so the last
/// `) ` ends it.
#[cfg(target_os = "linux")]
fn stat_fields(stat: &str) -> String {
    let fields = stat
        .split_once(" (")
        .and_then(|(_, rest)| rest.rsplit_once(") "))
        .and_then(|(command, rest)| rest.split_whitespace().next().map(|state| (command, state)));
    match fields {
        Some((command, state)) => format!("command {command}, state {state}"),
        None => format!("stat not parsed: {stat:?}"),
    }
}

/// The pid of the child that serves slot `index`, if one serves.
pub(super) fn serving_pid(board: &PoolBoard, index: usize) -> Option<ProcessId> {
    match board.phase(index) {
        SlotPhase::Serving { pid, .. } | SlotPhase::Closing { pid, .. } => Some(pid),
        SlotPhase::NoChildNeeded
        | SlotPhase::Booting
        | SlotPhase::Retiring
        | SlotPhase::Down(_) => None,
    }
}

/// Wait until slot `index` serves a child, and give its pid.
pub(super) async fn serving(board: &PoolBoard, index: usize) -> ProcessId {
    until(
        "the slot serves a child",
        STATE_WAIT,
        &[Shown::Board(board)],
        || serving_pid(board, index).is_some(),
    )
    .await;
    serving_pid(board, index).expect("the slot serves a child")
}

/// Whether `pid` names no process, or a zombie that no one reaped yet.
pub(crate) fn process_ended(pid: libc::pid_t) -> bool {
    // SAFETY: signal 0 checks the process and sends nothing.
    let alive = unsafe { libc::kill(pid, 0) } == 0;
    match alive {
        false => true,
        true => std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .map(|stat| {
                stat.rsplit(')')
                    .next()
                    .is_some_and(|rest| rest.trim_start().starts_with('Z'))
            })
            .unwrap_or(false),
    }
}

/// Wait until `pid` has ended.
pub(super) async fn ended(pid: libc::pid_t) {
    until(
        "the process ended",
        STATE_WAIT,
        &[Shown::Child(pid)],
        || process_ended(pid),
    )
    .await;
}

#[test]
fn the_scripted_envelope_reads_as_a_task_result() {
    use perennial_core_model::core::task::result::{read_task_result_text, TaskResultText};

    let envelope = ok_envelope(3);

    match read_task_result_text(&envelope.to_envelope_text()) {
        Ok(TaskResultText::Ok(value)) => assert_eq!(value, "3"),
        other => panic!("expected the value 3, got {other:?}"),
    }
}

/// The children that [`children_released_at_once_take_each_ticket_once`]
/// releases at once.
const CONCURRENT_TAKERS: usize = 32;
// A child tries at most one number for each child before it, so no child
// of that test reaches the bound of the ticket step.
const _: () = assert!(CONCURRENT_TAKERS <= TICKET_ATTEMPTS as usize);
/// The longest wait of that test until each child is ready, and again
/// until each child has ended.
const TAKERS_WAIT: Duration = Duration::from_secs(30);

/// [`CONCURRENT_TAKERS`] bash children run only the ticket step on one
/// folder. Each child marks that it is ready, then waits on one shared
/// pipe. The test writes the release only when every child is ready, so
/// all children race for the same numbers. Each number from 1 to
/// [`CONCURRENT_TAKERS`] goes to exactly one child, and the folder holds
/// exactly those tickets.
#[tokio::test]
async fn children_released_at_once_take_each_ticket_once() {
    use std::collections::BTreeSet;
    use std::io::Write;
    use std::process::{Child, Command, Output, Stdio};

    let dir = TestDir::new();
    let tickets = dir.path().join("tickets");
    let ready = dir.path().join("ready");
    std::fs::create_dir(&tickets).unwrap();
    std::fs::create_dir(&ready).unwrap();
    let command = shell(&format!(
        r#": > "{}/$$"; read -r release; {}echo "$n""#,
        ready.display(),
        ticket_step(&tickets),
    ));
    let (release_reader, mut release_writer) = std::io::pipe().unwrap();
    let mut children: Vec<Child> = (0..CONCURRENT_TAKERS)
        .map(|_| {
            Command::new(&command.program)
                .args(&command.args)
                .stdin(release_reader.try_clone().unwrap())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    drop(release_reader);
    until("each child is ready", TAKERS_WAIT, &[], || {
        std::fs::read_dir(&ready).unwrap().count() == CONCURRENT_TAKERS
    })
    .await;

    // One line for each child, in one write. bash reads a pipe one byte per
    // `read`, so each child takes one line and all children go on at once.
    release_writer
        .write_all(&[b'\n'; CONCURRENT_TAKERS])
        .unwrap();
    drop(release_writer);
    until("each child ended", TAKERS_WAIT, &[], || {
        children
            .iter_mut()
            .all(|child| child.try_wait().unwrap().is_some())
    })
    .await;
    let ends: Vec<Output> = children
        .into_iter()
        .map(|child| child.wait_with_output().unwrap())
        .collect();
    let mut numbers: Vec<usize> = ends
        .iter()
        .map(|end| {
            assert!(end.status.success(), "a child failed: {end:?}");
            String::from_utf8_lossy(&end.stdout)
                .trim()
                .parse()
                .unwrap_or_else(|error| {
                    panic!("a child printed no ticket number: {end:?}: {error}")
                })
        })
        .collect();
    numbers.sort_unstable();
    let names: BTreeSet<String> = std::fs::read_dir(&tickets)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();

    assert_eq!(
        numbers,
        (1..=CONCURRENT_TAKERS).collect::<Vec<_>>(),
        "the ticket number of each child, sorted"
    );
    assert_eq!(
        names,
        (1..=CONCURRENT_TAKERS)
            .map(|number| format!("ticket-{number}"))
            .collect::<BTreeSet<_>>()
    );
}

// ---------------------------------------------------------------------------
// A child that reads nothing
// ---------------------------------------------------------------------------

/// The channel of a child that reads nothing and whose socket is full: no
/// byte of a later frame goes out.
pub(super) async fn child_with_a_full_socket(spawner: &Spawner) -> ChildChannel {
    let spawned = spawner
        .handle()
        .spawn(shell("exec sleep 60"))
        .await
        .expect("the child starts");
    let mut channel = ChildChannel::attach(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
    )
    .expect("the socket joins the runtime");
    fill_socket(&mut channel).await;
    channel
}

/// Fills the socket of `channel`, whose child reads nothing: it writes more
/// bytes than the two ends can hold, and stops when none goes out.
pub(super) async fn fill_socket(channel: &mut ChildChannel) {
    let buffer_bytes = usize::try_from(SOCKET_BUFFER_BYTES).expect("a size");
    let too_many = vec![0_u8; buffer_bytes * 16];
    let written =
        tokio::time::timeout(Duration::from_millis(500), channel.send_raw(&too_many)).await;
    assert!(written.is_err(), "the socket took every byte: {written:?}");
}

// ---------------------------------------------------------------------------
// Pools over a source that holds exits back
// ---------------------------------------------------------------------------

/// An isolated pool of `slots` slots, alone on its board, whose children
/// come from `source`; its runner beats go to `live`.
pub(super) fn start_isolated_from<S>(
    spawner: &Spawner,
    source: &Arc<S>,
    slots: usize,
    config: IsolatedPoolConfig,
    live: LiveDispatches,
) -> (IsolatedPool, Arc<PoolBoard>)
where
    S: crate::worker::executor::supervisor::ChildSource + 'static,
{
    let board = Arc::new(PoolBoard::new(layout(slots, 0, 0)));
    let source: Arc<dyn crate::worker::executor::supervisor::ChildSource> = Arc::<S>::clone(source);
    let pool =
        IsolatedPool::start_from_source(config, Arc::clone(&board), spawner.handle(), source, live);
    (pool, board)
}

/// A shared pool on `board` whose children come from `source`; its runner
/// beats go to `live`.
pub(super) fn start_shared_from(
    spawner: &Spawner,
    source: &Arc<super::held_exits::HeldExits>,
    board: &Arc<PoolBoard>,
    config: SharedPoolConfig,
    live: LiveDispatches,
) -> SharedPool {
    let source: Arc<dyn crate::worker::executor::supervisor::ChildSource> =
        Arc::<super::held_exits::HeldExits>::clone(source);
    SharedPool::start_from_source(config, Arc::clone(board), spawner.handle(), source, live)
}
