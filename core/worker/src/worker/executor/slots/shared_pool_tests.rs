//! Tests of the board of every slot, and of shared pools driven by
//! scripted children (bash scripts that write frames with `printf`).

use super::scripted::own_seat_end;
use perennial_core_model::catalog::SeatEndCode;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::board::ChildDrain;
use super::scripted::{drop_bytes, take_init, ScriptCount, Shown};
use super::*;
use crate::worker::cancel_router::LiveDispatches;
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::{
    encode_child_frame, encode_parent_frame, CancelGraceMicros, ChildFrame, ChildKind,
    ChildLogLevel, ChildPool, ChildProgram, ExecutorThreads, InitFrame, LoopBlockedFrame,
    LoopCulprit, ParentFrame, PoolMaxSize, PoolMinSize, ProcessId, ReadyFrame, ReportedResult,
    RunEnd, RunRef, RunStuckFrame, SeatEnd, SharedAsyncChild, SharedResultFrame, SharedRunFrame,
    SharedThreadChild, SharedWork, TaskInputText, TaskTimeoutMicros,
};
use crate::worker::executor::supervisor::boot::BootFailureDetail;
use crate::worker::executor::supervisor::{
    BootFailure, BootFailureCause, ChildExit, LossCause, ReapedExit, Spawner, CHILD_KILL_WAIT,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::{AsyncSeats, ThreadSeats};
use perennial_core_model::core::reported_work::{
    BlockedWhere, DispatchNumber, LeftoverName, RssReading, StuckWork,
};
use perennial_core_model::core::task::retry::read_stored_options;

// ---------------------------------------------------------------------------
// The board
// ---------------------------------------------------------------------------

fn layout(isolated: usize, shared_async: usize, shared_thread: usize) -> ChildLayout {
    ChildLayout {
        isolated,
        shared_async,
        shared_thread,
    }
}

#[test]
fn slots_are_numbered_isolated_then_async_then_thread() {
    let board = PoolBoard::new(layout(2, 1, 3));
    assert_eq!(board.slots_of(ExecutionMode::Isolated), 0..2);
    assert_eq!(board.slots_of(ExecutionMode::SharedAsync), 2..3);
    assert_eq!(board.slots_of(ExecutionMode::SharedThread), 3..6);
    assert_eq!(board.phases_of(ExecutionMode::SharedThread).len(), 3);
}

/// Python `_another_child_serves` and `_all_slots`: the restart rules of
/// an isolated slot see a shared child that serves.
#[test]
fn the_restart_rules_see_every_kind_of_slot() {
    let board = PoolBoard::new(layout(1, 1, 0));
    let pid = ProcessId::new(10).unwrap();
    let at_start = board.pool_at_failure(0);
    assert!(!at_start.first_generation_in);
    assert!(!at_start.another_child_serves);

    board.set(0, SlotPhase::Serving { pid, runs: 0 });
    board.set(1, SlotPhase::Serving { pid, runs: 0 });
    board.set(1, SlotPhase::Closing { pid, runs: 2 });
    let isolated_fails = board.pool_at_failure(0);
    assert!(isolated_fails.first_generation_in);
    assert!(isolated_fails.another_child_serves);
    assert!(!isolated_fails.every_other_slot_down);

    board.set(
        1,
        SlotPhase::Down(DownState {
            cause: BootFailureCause::ThreadStartRefused,
            detail: "refused".to_owned(),
            down_since: Utc::now(),
            failed_boots: std::num::NonZeroU32::MIN,
        }),
    );
    let with_shared_down = board.pool_at_failure(0);
    assert!(!with_shared_down.another_child_serves);
    assert!(with_shared_down.every_other_slot_down);
    assert_eq!(board.down_slots().len(), 1);
    assert_eq!(board.down_slots()[0].0, 1);
}

/// The restart rules of a slot tell a serving child of its own execution
/// class from one of another class: an isolated slot whose only serving
/// neighbour is a shared child sees another child serve, but none of its
/// class; a second isolated child that serves is one of its class.
#[test]
fn the_restart_rules_see_the_class_of_the_serving_child() {
    let board = PoolBoard::new(layout(2, 1, 0));
    let pid = ProcessId::new(10).unwrap();
    board.set(2, SlotPhase::Serving { pid, runs: 0 });
    let only_shared_serves = board.pool_at_failure(0);
    assert!(only_shared_serves.another_child_serves);
    assert!(!only_shared_serves.another_child_of_its_class_serves);

    board.set(1, SlotPhase::Serving { pid, runs: 0 });
    let an_isolated_child_serves = board.pool_at_failure(0);
    assert!(an_isolated_child_serves.another_child_serves);
    assert!(an_isolated_child_serves.another_child_of_its_class_serves);
    assert!(!board.pool_at_failure(2).another_child_of_its_class_serves);
}

/// The one slot of a worker boots a replacement beside its closed child, whose
/// runs go on: that child serves, so a boot that failed for the moment does not
/// count to the failure of the pools.
#[test]
fn a_closed_child_of_the_slot_that_drains_is_a_child_that_serves() {
    let board = PoolBoard::new(layout(0, 1, 0));
    let pid = ProcessId::new(10).unwrap();
    board.set(0, SlotPhase::Serving { pid, runs: 1 });
    board.hand_off_to_drain(0, pid, 1, ChildDrain::NoDrainClock);
    let drains = board.pool_at_failure(0);
    assert!(drains.first_generation_in);
    assert!(drains.another_child_serves);
    assert!(drains.another_child_of_its_class_serves);
    assert!(!drains.every_other_slot_down);

    board.end_drain(0, pid);
    let alone = board.pool_at_failure(0);
    assert!(!alone.another_child_serves);
    assert!(alone.every_other_slot_down);
}

/// The slot of the on-demand child is the last one and declares nothing: the
/// first generation comes without it, a shared slot does not count it as up,
/// and a boot of its child reads a serving shared child as one of its class.
#[test]
fn the_restart_rules_and_the_first_generation_pass_over_an_empty_on_demand_slot() {
    let board = PoolBoard::new(layout(0, 1, 1)).with_on_demand_slot();
    let pid = ProcessId::new(10).unwrap();
    assert_eq!(board.slots_of(ExecutionMode::Isolated), 2..3);
    assert_eq!(board.slot_count(), 2);
    assert_eq!(board.phase(2), SlotPhase::NoChildNeeded);

    board.set(0, SlotPhase::Serving { pid, runs: 0 });
    assert!(!board.pool_at_failure(1).first_generation_in);
    board.set(1, SlotPhase::Serving { pid, runs: 0 });

    let on_demand_fails = board.pool_at_failure(2);
    assert!(on_demand_fails.first_generation_in);
    assert!(on_demand_fails.another_child_of_its_class_serves);
    assert!(!board.pool_at_failure(1).another_child_of_its_class_serves);
}

#[test]
fn the_first_failure_fails_every_pool_and_wins() {
    let board = PoolBoard::new(layout(1, 1, 1));
    assert_eq!(board.health(), PoolHealth::Serving);
    let hook_failed = PoolFailure::ChildHookFailed {
        detail: BootFailureDetail::cut("it panicked: no cache"),
    };
    board.fail(hook_failed.clone());
    board.fail(PoolFailure::BootAttemptsExhausted {
        attempts: 3,
        last: BootFailure::new(BootFailureCause::NotReadyInTime, "late"),
    });
    assert_eq!(board.health(), PoolHealth::Failed(hook_failed));
    assert!(board.not_serving());
}

// ---------------------------------------------------------------------------
// Shared pools with scripted children
// ---------------------------------------------------------------------------

const TASK: &str = "0190f5a2-7b1c-7d3e-8f00-0000000000bb";

fn claimed(execution: ExecutionMode) -> ClaimedTask {
    ClaimedTask {
        task_id: Uuid::parse_str(TASK).unwrap(),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
            Uuid::parse_str(TASK).unwrap(),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        operation_chain_root: Uuid::parse_str(TASK).unwrap(),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        task_name: "app.tasks.shared".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0).unwrap(),
        claim_generation: 1,
        begun_at: chrono::DateTime::<Utc>::UNIX_EPOCH,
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

fn child_pool() -> ChildPool {
    ChildPool {
        min_size: PoolMinSize::new(0).unwrap(),
        max_size: PoolMaxSize::new(2).unwrap(),
        check: true,
    }
}

fn init_frame(kind: SharedChildKindOfTest) -> InitFrame {
    let child_kind = match kind {
        SharedChildKindOfTest::Async => ChildKind::SharedAsync(SharedAsyncChild {
            seats: AsyncSeats::new(2).unwrap(),
            pool: child_pool(),
            executor_threads: ExecutorThreads::new(2).unwrap(),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(
                super::scripted::SCRIPTED_MAX_DRAIN_TIME_MICROS,
            )
            .expect("a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
        }),
        SharedChildKindOfTest::Thread => ChildKind::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(2).unwrap(),
            pool: child_pool(),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(
                super::scripted::SCRIPTED_MAX_DRAIN_TIME_MICROS,
            )
            .expect("a drain time"),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0)
                    .expect("0 is a database step pool size"),
            recycle_above: MemoryLimit::Off,
        }),
    };
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-test-shared".to_owned(),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SharedChildKindOfTest {
    Async,
    Thread,
}

fn timeout() -> TaskTimeoutMicros {
    TaskTimeoutMicros::new(1_000_000).unwrap()
}

fn work_of(kind: SharedChildKindOfTest) -> SharedWork {
    match kind {
        SharedChildKindOfTest::Async => SharedWork::AsyncTask {
            timeout_micros: timeout(),
            cancel_grace_micros: CancelGraceMicros::new(100_000).unwrap(),
        },
        SharedChildKindOfTest::Thread => SharedWork::ThreadTask {
            timeout_micros: timeout(),
        },
    }
}

fn run_ref() -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(1).unwrap(),
        task_id: Uuid::parse_str(TASK).unwrap(),
    }
}

/// `printf` text that writes `bytes`: one octal escape per byte.
fn printf_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:03o}")).collect()
}

fn child_frames(frames: &[ChildFrame]) -> String {
    frames
        .iter()
        .map(|frame| printf_bytes(&encode_child_frame(frame).unwrap().to_bytes()))
        .collect()
}

/// A child script: take the init frame, send ready, take the first run
/// frame, write `frames`, then do `after`.
fn scripted_child(kind: SharedChildKindOfTest, frames: &[ChildFrame], after: &str) -> ChildCommand {
    let ready = encode_child_frame(&ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(1).unwrap(),
        rss: RssReading::Unreadable,
    }))
    .unwrap()
    .to_bytes();
    let task = claimed(ExecutionMode::SharedAsync);
    let run = encode_parent_frame(&ParentFrame::SharedRun {
        run: SharedRunFrame {
            dispatch: run_ref().dispatch,
            task_id: task.task_id,
            task_name: task.task_name.clone(),
            queue_name: perennial_core_model::events::QueueName::cut(&task.queue_name),
            attempt: task.retry.attempt(),
            max_retries: task.retry.max_retries_allowed(),
            worker_id: 1,
            claim_generation: task.claim_generation,
            begun_at: task.begun_at,
            retention_class_id: task.retention_class_id,
            tree_root: uuid::Uuid::from_u128(0x7007),
            operation_chain_root: uuid::Uuid::from_u128(0x7007),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: task.origin,
            workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
            work: work_of(kind),
            input: TaskInputText::new("{}".to_owned()),
            trace: perennial_core_model::events::RunTrace::NoCarrier,
        },
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    })
    .unwrap()
    .to_bytes();
    let script = format!(
        r#"{init}printf '{ready}' >&"$0"; {run}printf '{frames}' >&"$0"; {after}"#,
        init = take_init(),
        ready = printf_bytes(&ready),
        run = drop_bytes(ScriptCount::Known(run.len())),
        frames = child_frames(frames),
    );
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into()],
    }
}

/// After the frames: take the stop frame and exit.
fn exit_at_stop() -> String {
    let stop = encode_parent_frame(&ParentFrame::Stop).unwrap().to_bytes();
    format!("{}exit 0", drop_bytes(ScriptCount::Known(stop.len())))
}

async fn run_one(
    kind: SharedChildKindOfTest,
    frames: &[ChildFrame],
    after: &str,
    wait: Duration,
) -> AttemptEnd {
    let (execution, board_layout) = match kind {
        SharedChildKindOfTest::Async => (ExecutionMode::SharedAsync, layout(0, 1, 0)),
        SharedChildKindOfTest::Thread => (ExecutionMode::SharedThread, layout(0, 0, 1)),
    };
    let spawner = Spawner::start().unwrap();
    let pool = SharedPool::start(
        SharedPoolConfig {
            command: scripted_child(kind, frames, after),
            init: init_frame(kind),
            worker_id: 1,
            pending_limit: NonZeroUsize::new(4).unwrap(),
            tasks_per_child: TaskLimit::Off,
            memory_per_child: MemoryLimit::Off,
            child_cpus: ChildCpus::Inherited,
            kill_wait: CHILD_KILL_WAIT,
        },
        Arc::new(PoolBoard::new(board_layout)),
        spawner.handle(),
        LiveDispatches::default(),
    );
    let receiver = match pool.submit(
        &claimed(execution),
        TaskInputText::new("{}".to_owned()),
        work_of(kind),
    ) {
        Submitted::Queued(receiver) => receiver,
        Submitted::NotDispatched(cause) => panic!("not dispatched: {cause}"),
    };
    let end = tokio::time::timeout(wait, receiver).await.unwrap().unwrap();
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(Duration::from_secs(10));
    end
}

fn ok_envelope() -> ReportedResult {
    ReportedResult::of_envelope_text(r#"{"__h_task_result__":true,"ok":7,"err":null}"#)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_seat_reports_the_result_of_its_run() {
    let result = ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(),
        end: SeatEnd::Finished(RunEnd::Result(ok_envelope())),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    });
    assert_eq!(
        run_one(
            SharedChildKindOfTest::Async,
            &[result],
            &exit_at_stop(),
            Duration::from_secs(30)
        )
        .await,
        AttemptEnd::Result {
            result: ok_envelope(),
            start: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            },
        }
    );
}

/// Python `test_shared_async_tasks.py`: a run stuck after its second cancel
/// ends at its timeout and retries isolated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_async_run_ends_at_its_timeout_and_retries_isolated() {
    let frames = [
        ChildFrame::DeadlineFired(run_ref()),
        ChildFrame::SecondCancel(run_ref()),
        ChildFrame::RunStuck(RunStuckFrame {
            run: run_ref(),
            work: StuckWork::new(1, 0, vec![LeftoverName::cut("app.tasks.shared")]).unwrap(),
        }),
        ChildFrame::SharedResult(SharedResultFrame {
            run: run_ref(),
            end: SeatEnd::TimedOut,
            started_at: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            },
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        }),
    ];
    assert_eq!(
        run_one(
            SharedChildKindOfTest::Async,
            &frames,
            &exit_at_stop(),
            Duration::from_secs(30)
        )
        .await,
        AttemptEnd::TimedOut {
            timeout: timeout(),
            retry: RetryPlacement::Isolated,
            cancel: TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace),
            seen: crate::worker::executor::slots::TimeoutSeen::ReportedByChild {
                start: perennial_core_model::events::AttemptStart::Reported {
                    started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                }
            },
        }
    );
}

/// Python `test_shared_async_tasks.py`: a blocked loop kills the child at
/// once; the run that held it fails with `TASK_BLOCKED_EVENT_LOOP`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_loop_kills_the_child_and_names_its_holder() {
    let blocked = ChildFrame::LoopBlocked(LoopBlockedFrame {
        culprit: LoopCulprit::Run(run_ref()),
        blocked_micros: 5100000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    });
    match run_one(
        SharedChildKindOfTest::Async,
        &[blocked],
        "exec sleep 60",
        Duration::from_secs(30),
    )
    .await
    {
        end @ AttemptEnd::LostWithChild(_) => {
            assert_eq!(own_seat_end(&end), SeatEndCode::BlockedSharedEventLoop);
        }
        other => panic!("expected the exit of a blocked loop, got {other:?}"),
    }
}

/// A stop report out of order is a protocol violation: the child is
/// killed, and the run takes the crash path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_out_of_order_kills_the_child() {
    match run_one(
        SharedChildKindOfTest::Async,
        &[ChildFrame::SecondCancel(run_ref())],
        "exec sleep 60",
        Duration::from_secs(30),
    )
    .await
    {
        AttemptEnd::LostWithChild(share) => {
            let reason = share.exit().loss.clone();
            assert!(reason.as_str().contains("bad frame"), "{reason}");
        }
        other => panic!("expected the crash path, got {other:?}"),
    }
}

/// Python `test_shared_thread_tasks.py`: the first deadline closes a thread
/// child; with no run left that has time (the run past its deadline is
/// stuck: a thread cannot be stopped), the child is killed and the run is
/// blamed as stuck.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_child_is_killed_once_no_run_has_time_left() {
    assert_eq!(
        own_seat_end(
            &run_one(
                SharedChildKindOfTest::Thread,
                &[ChildFrame::DeadlineFired(run_ref())],
                "exec sleep 60",
                Duration::from_secs(30),
            )
            .await
        ),
        SeatEndCode::StuckChildKilled
    );
}

/// A frozen thread child reports nothing: the backstop at `timeout + 10 s`
/// kills it, and the run, frozen past its deadline, is stuck.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_backstop_kills_a_frozen_child() {
    assert_eq!(
        own_seat_end(
            &run_one(
                SharedChildKindOfTest::Thread,
                &[],
                "exec sleep 60",
                Duration::from_secs(40),
            )
            .await
        ),
        SeatEndCode::StuckChildKilled
    );
}

#[test]
fn a_killed_child_loss_reads_as_a_kill_by_the_worker() {
    // The verdicts above rely on this cause after `kill_for_caller`.
    let lost = crate::worker::executor::supervisor::ChildLost {
        cause: LossCause::KilledByParent,
        exit: ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
        partial: crate::worker::executor::supervisor::PartialFrame::NoneAtHand,
        pid: ProcessId::new(5).unwrap(),
    };
    assert!(lost.to_string().contains("killed by the worker"));
}

/// The free seats of a shared pool, for the soft-cap start check: every seat of an open child
/// is free; a submitted task takes one at once; a stopping pool has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_free_seats_of_an_open_child_less_the_submitted_tasks() {
    let kind = SharedChildKindOfTest::Async;
    let spawner = Spawner::start().unwrap();
    let board = Arc::new(PoolBoard::new(layout(0, 1, 0)));
    let pool = SharedPool::start(
        SharedPoolConfig {
            command: scripted_child(kind, &[], "exec sleep 60"),
            init: init_frame(kind),
            worker_id: 1,
            pending_limit: NonZeroUsize::new(4).unwrap(),
            tasks_per_child: TaskLimit::Off,
            memory_per_child: MemoryLimit::Off,
            child_cpus: ChildCpus::Inherited,
            kill_wait: CHILD_KILL_WAIT,
        },
        Arc::clone(&board),
        spawner.handle(),
        LiveDispatches::default(),
    );
    super::scripted::until(
        "the child opens its 2 seats",
        Duration::from_secs(30),
        &[Shown::Board(&board)],
        || pool.free_seats() == 2,
    )
    .await;

    let submitted = pool.submit(
        &claimed(ExecutionMode::SharedAsync),
        TaskInputText::new("{}".to_owned()),
        work_of(kind),
    );
    assert!(matches!(submitted, Submitted::Queued(_)));
    assert_eq!(pool.free_seats(), 1, "the submitted task holds one seat");

    board.begin_stop();
    assert_eq!(pool.free_seats(), 0, "a stopping pool has no free seat");
    let _ = pool.stop(Duration::from_secs(1)).await;
    let _ = spawner.stop(Duration::from_secs(10));
}
