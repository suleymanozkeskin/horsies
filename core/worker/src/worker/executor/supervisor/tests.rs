//! Tests of the supervisor: the pure rules, then real child processes
//! started through the spawner thread (bash scripts).

use std::io::Read;
use std::num::{NonZeroU32, NonZeroUsize};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::time::Duration;

use super::channel::KillMark;
use super::*;
use crate::worker::executor::protocol::{
    encode_child_frame, BootDetail, BootErrorName, BootFailedFrame, ChildExitCode, ChildFrame,
    ProcessId, ReadyFrame, ReceivedProtocol, ReportedBootCause,
};
use perennial_core_model::core::boot_failure::ShortageErrno;
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::reported_work::RssReading;

fn pid() -> ProcessId {
    ProcessId::new(4242).unwrap()
}

fn lost(cause: LossCause, exit: ChildExit) -> ChildLost {
    ChildLost {
        cause,
        exit,
        partial: PartialFrame::NoneAtHand,
        pid: pid(),
    }
}

fn exited(code: i32) -> ChildExit {
    ChildExit::Reaped(ReapedExit::ExitedWith(code))
}

fn killed() -> ChildExit {
    ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL))
}

fn cause_of(end: BootEnd) -> BootFailureCause {
    match end {
        BootEnd::Failed(failure) => failure.cause,
        BootEnd::ChildHookFailed { .. } => panic!("expected a boot failure, got a hook failure"),
    }
}

const POOL_ALONE_AT_START: PoolAtFailure = PoolAtFailure {
    first_generation_in: false,
    another_child_serves: false,
    another_child_of_its_class_serves: false,
    every_other_slot_down: true,
};

const POOL_SERVING: PoolAtFailure = PoolAtFailure {
    first_generation_in: true,
    another_child_serves: true,
    another_child_of_its_class_serves: true,
    every_other_slot_down: false,
};

/// After the first start, only a child of another execution class serves.
const POOL_SERVING_ANOTHER_CLASS_ONLY: PoolAtFailure = PoolAtFailure {
    first_generation_in: true,
    another_child_serves: true,
    another_child_of_its_class_serves: false,
    every_other_slot_down: false,
};

/// At the first start, a child of the same class is ready already.
const POOL_SERVING_AT_START: PoolAtFailure = PoolAtFailure {
    first_generation_in: false,
    another_child_serves: true,
    another_child_of_its_class_serves: true,
    every_other_slot_down: false,
};

// ---------------------------------------------------------------------------
// Exits
// ---------------------------------------------------------------------------

/// A Python child closes its task loop after the stop frame within 7 s:
/// `LOOP_CLOSE_TIMEOUT_S` (5 s), then `ASYNCGEN_SHUTDOWN_MIN_TIMEOUT_S` and
/// `EXECUTOR_SHUTDOWN_MIN_TIMEOUT_S` (1 s each) of
/// `clients/python/perennial/core/worker/task_loop.py`. The Python test
/// `clients/python/tests/unit/test_task_loop.py::TestClose::test_close_steps_end_before_the_parent_kills_the_child`
/// pins that sum. The parent waits longer for the exit, so it does not kill
/// a child that is still closing.
#[test]
fn the_stop_wait_outlasts_the_close_of_a_python_child() {
    let python_child_close = Duration::from_secs(7);
    assert!(python_child_close < CHILD_STOP_TIMEOUT);
}

#[test]
fn exit_codes_are_read_in_the_protocol() {
    assert_eq!(ReapedExit::ExitedWith(0).meaning(), ExitMeaning::Clean);
    assert_eq!(
        ReapedExit::ExitedWith(173).meaning(),
        ExitMeaning::Protocol(ChildExitCode::ChildHookFailed)
    );
    assert_eq!(
        ReapedExit::ExitedWith(78).meaning(),
        ExitMeaning::Protocol(ChildExitCode::ProtocolMismatch)
    );
    assert_eq!(
        ReapedExit::ExitedWith(3).meaning(),
        ExitMeaning::OtherCode(3)
    );
    assert_eq!(
        ReapedExit::KilledBySignal(libc::SIGSEGV).meaning(),
        ExitMeaning::Signal(libc::SIGSEGV)
    );
    assert_eq!(
        ReapedExit::KilledBySignal(libc::SIGKILL).to_string(),
        format!("signal {} (SIGKILL)", libc::SIGKILL)
    );
    assert!(ReapedExit::KilledBySignal(libc::SIGKILL).is_sigkill());
    assert!(!ReapedExit::ExitedWith(libc::SIGKILL).is_sigkill());
    assert_eq!(
        ReapedExit::ExitedWith(80).meaning(),
        ExitMeaning::Protocol(ChildExitCode::CoreStopped)
    );
}

/// A child that held no task and ended with the core-stopped code is
/// replaced with an error log; every other end keeps its path.
#[test]
fn an_end_without_a_task_names_a_stopped_core_only() {
    // A child with no task in which no body began ends at the same defect with 86.
    for defect in [
        ChildExitCode::CoreStopped,
        ChildExitCode::DefectBeforeAnyBody,
    ] {
        assert_eq!(
            EndWithoutTask::of(exited(defect.code())),
            EndWithoutTask::CoreStopped,
            "{defect:?}"
        );
    }
    let others = [
        exited(0),
        exited(1),
        exited(ChildExitCode::ParentGone.code()),
        exited(ChildExitCode::BootFailed.code()),
        exited(ChildExitCode::ChildHookFailed.code()),
        killed(),
        ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGSEGV)),
        ChildExit::ReapedElsewhere,
        ChildExit::ExitUnknown,
    ];
    for exit in others {
        assert_eq!(EndWithoutTask::of(exit), EndWithoutTask::Other, "{exit}");
    }
}

/// A child that dies with the core-stopped code before its ready frame is a
/// boot failure lost before ready, as the other codes of a child.
#[test]
fn a_core_stopped_exit_before_ready_is_lost_before_ready() {
    let exit = exited(ChildExitCode::CoreStopped.code());
    let cause = cause_of(boot_end_of(BootReply::Lost(lost(
        LossCause::ChildDied,
        exit,
    ))));
    assert_eq!(
        cause,
        BootFailureCause::LostBeforeReady {
            loss: LossCause::ChildDied,
            exit,
        }
    );
}

// ---------------------------------------------------------------------------
// Boot causes
// ---------------------------------------------------------------------------

#[test]
fn a_boot_failure_frame_names_its_cause() {
    let end = boot_end_of(BootReply::BootFailed(BootFailedFrame {
        cause: ReportedBootCause::ResourceShortage(ShortageErrno::Emfile),
        error_name: BootErrorName::new("OSError".to_owned()).unwrap(),
        detail: BootDetail::new("too many open files".to_owned()).unwrap(),
    }));
    match end {
        BootEnd::Failed(failure) => {
            assert_eq!(
                failure.cause,
                BootFailureCause::ResourceShortage(ShortageErrno::Emfile)
            );
            assert_eq!(failure.detail.as_str(), "OSError: too many open files");
            assert_eq!(failure.cause.kind(), CauseKind::CanClear);
        }
        BootEnd::ChildHookFailed { .. } => panic!("expected a boot failure"),
    }
}

/// A child that reports a failed start hook ends its boot by no restart rule,
/// and the detail is the text of the report alone.
#[test]
fn a_reported_start_hook_failure_is_no_boot_failure_and_names_its_cause() {
    let text = "it panicked: no cache";
    let end = boot_end_of(BootReply::BootFailed(BootFailedFrame {
        cause: ReportedBootCause::StartHookFailed,
        error_name: BootErrorName::new("StartHookFailed".to_owned()).unwrap(),
        detail: BootDetail::new(text.to_owned()).unwrap(),
    }));
    assert_eq!(
        end,
        BootEnd::ChildHookFailed {
            detail: BoundedText::cut(text),
        }
    );
}

#[test]
fn a_child_without_a_frame_is_read_by_its_exit() {
    assert_eq!(
        boot_end_of(BootReply::Lost(lost(LossCause::ChildDied, exited(173)))),
        BootEnd::ChildHookFailed {
            detail: BoundedText::cut("child died: exit code 173"),
        }
    );
    assert_eq!(
        cause_of(boot_end_of(BootReply::Lost(lost(
            LossCause::ChildDied,
            exited(76)
        )))),
        BootFailureCause::SpawnFailed
    );
    assert_eq!(
        cause_of(boot_end_of(BootReply::Lost(lost(
            LossCause::ChildDied,
            exited(78)
        )))),
        BootFailureCause::ProtocolMismatch(MismatchSeen::ChildRefusedInit)
    );
    assert_eq!(
        cause_of(boot_end_of(BootReply::Lost(lost(
            LossCause::ChildDied,
            exited(1)
        )))),
        BootFailureCause::LostBeforeReady {
            loss: LossCause::ChildDied,
            exit: exited(1),
        }
    );
    assert_eq!(
        cause_of(boot_end_of(BootReply::NotReadyInTime {
            bound: CHILD_READY_TIMEOUT
        })),
        BootFailureCause::NotReadyInTime
    );
}

/// The text of a boot failure: a child that ended before
/// its ready frame names the cause without its loss, and the detail names
/// the loss and the exit once. The line of a failed attempt and the error
/// of a pool whose attempts ran out carry this text.
#[test]
fn a_child_lost_before_ready_names_its_loss_once() {
    let failure = match boot_end_of(BootReply::Lost(lost(LossCause::ChildDied, exited(1)))) {
        BootEnd::Failed(failure) => failure,
        BootEnd::ChildHookFailed { .. } => panic!("expected a boot failure, got a hook failure"),
    };

    assert_eq!(
        failure.cause.to_string(),
        "the child ended before it was ready"
    );
    assert_eq!(
        failure.to_string(),
        "the child ended before it was ready: child died: exit code 1"
    );
}

/// A forked child that did not reach the worker is a spawn failure, and the
/// detail names the reparent failure before the loss and the exit. The line
/// of a failed attempt and the error of a pool whose attempts ran out carry
/// this text.
#[test]
fn a_forked_child_that_did_not_reach_the_worker_names_the_reparent_failure() {
    let failure = match boot_end_of(BootReply::Lost(lost(LossCause::ChildDied, exited(76)))) {
        BootEnd::Failed(failure) => failure,
        BootEnd::ChildHookFailed { .. } => panic!("expected a boot failure, got a hook failure"),
    };

    assert_eq!(failure.cause, BootFailureCause::SpawnFailed);
    assert_eq!(
        failure.to_string(),
        "the OS refused to start the child process: the forked child did not reach the \
         worker: child died: exit code 76"
    );
}

#[test]
fn a_ready_frame_of_another_version_is_a_protocol_mismatch() {
    let reply = BootReply::Lost(lost(
        LossCause::ProtocolMismatch(ReceivedProtocol::Named(3)),
        killed(),
    ));
    assert_eq!(
        cause_of(boot_end_of(reply)),
        BootFailureCause::ProtocolMismatch(MismatchSeen::ReadyNamed(ReceivedProtocol::Named(3)))
    );
    assert_eq!(
        BootFailureCause::ProtocolMismatch(MismatchSeen::ChildRefusedInit).kind(),
        CauseKind::Repeats
    );
}

// ---------------------------------------------------------------------------
// Restart rules
// ---------------------------------------------------------------------------

/// Python `_boot_child`: a cause that repeats counts every attempt; the
/// last counted attempt is recorded as a failed attempt before the pool
/// fails.
#[test]
fn a_cause_that_repeats_counts_up_to_the_bound() {
    let mut counts = BootCounts::default();
    let cause = BootFailureCause::AppLoadFailed;
    assert_eq!(BootFailureCause::AnotherAppServed.kind(), cause.kind());
    assert_eq!(
        counts.after_failure(cause, POOL_ALONE_AT_START, 0),
        BootDecision::Retry {
            counted: 1,
            wait: Duration::from_millis(500)
        }
    );
    assert_eq!(
        counts.after_failure(cause, POOL_ALONE_AT_START, 0),
        BootDecision::Retry {
            counted: 2,
            wait: Duration::from_secs(1)
        }
    );
    assert_eq!(
        counts.after_failure(cause, POOL_ALONE_AT_START, 0),
        BootDecision::Exhausted {
            attempts: CHILD_BOOT_ATTEMPTS,
            last: LastRecord::AttemptFailed,
        }
    );
}

#[test]
fn a_cause_that_can_clear_is_spared_while_another_slot_serves() {
    let mut counts = BootCounts::default();
    let cause = BootFailureCause::ThreadStartRefused;
    for failed_before in 0..10_u32 {
        let failed_boots = NonZeroU32::new(failed_before + 1).unwrap();
        assert_eq!(
            counts.after_failure(cause, POOL_SERVING, failed_before),
            BootDecision::SlotDown {
                counted: 0,
                failed_boots,
                wait: slot_down_delay(failed_boots),
            }
        );
    }
}

/// Python `TestBoot::test_a_task_loop_failure_on_the_only_slot_uses_every_attempt`:
/// a cause that can clear counts while every other slot is down. The last
/// counted attempt is recorded as a slot down, with its failed boots and its
/// wait, before the pool fails.
#[test]
fn a_cause_that_can_clear_counts_when_every_other_slot_is_down() {
    let mut counts = BootCounts::default();
    let cause = BootFailureCause::ResourceShortage(ShortageErrno::Enomem);
    assert!(matches!(
        counts.after_failure(cause, POOL_ALONE_AT_START, 0),
        BootDecision::SlotDown { counted: 1, .. }
    ));
    assert!(matches!(
        counts.after_failure(cause, POOL_ALONE_AT_START, 1),
        BootDecision::SlotDown { counted: 2, .. }
    ));
    let third = NonZeroU32::new(3).unwrap();
    assert_eq!(
        counts.after_failure(cause, POOL_ALONE_AT_START, 2),
        BootDecision::Exhausted {
            attempts: 3,
            last: LastRecord::SlotDown {
                failed_boots: third,
                wait: Duration::from_secs(4),
            },
        }
    );
}

#[test]
fn a_spared_attempt_starts_the_count_again() {
    let mut counts = BootCounts::default();
    assert!(matches!(
        counts.after_failure(BootFailureCause::AppLoadFailed, POOL_SERVING, 0),
        BootDecision::Retry { counted: 1, .. }
    ));
    assert!(matches!(
        counts.after_failure(BootFailureCause::ThreadStartRefused, POOL_SERVING, 0),
        BootDecision::SlotDown { counted: 0, .. }
    ));
    assert!(matches!(
        counts.after_failure(BootFailureCause::AppLoadFailed, POOL_SERVING, 0),
        BootDecision::Retry { counted: 1, .. }
    ));
}

/// A pool setup that failed and a ready frame that did not come in time
/// put only the slot down while another child serves: the slot boots again
/// after the slot-down wait, the count starts again, and the pool never
/// fails for them.
#[test]
fn a_pool_setup_or_ready_miss_puts_only_the_slot_down_while_another_child_serves() {
    for cause in [
        BootFailureCause::ChildPoolSetupFailed,
        BootFailureCause::NotReadyInTime,
    ] {
        let mut counts = BootCounts::default();
        for failed_before in 0..10_u32 {
            let failed_boots = NonZeroU32::new(failed_before + 1).unwrap();
            assert_eq!(
                counts.after_failure(cause, POOL_SERVING, failed_before),
                BootDecision::SlotDown {
                    counted: 0,
                    failed_boots,
                    wait: slot_down_delay(failed_boots),
                },
                "{cause}"
            );
        }
    }
}

/// With no other child serving, a pool setup that failed and a ready frame
/// that did not come in time repeat: each counts one attempt, and the last
/// one fails the pool.
#[test]
fn a_pool_setup_or_ready_miss_counts_to_the_bound_when_no_other_child_serves() {
    let no_other_child = PoolAtFailure {
        first_generation_in: true,
        another_child_serves: false,
        another_child_of_its_class_serves: false,
        every_other_slot_down: true,
    };
    for pool in [POOL_ALONE_AT_START, no_other_child] {
        for cause in [
            BootFailureCause::ChildPoolSetupFailed,
            BootFailureCause::NotReadyInTime,
        ] {
            let mut counts = BootCounts::default();
            assert!(matches!(
                counts.after_failure(cause, pool, 0),
                BootDecision::Retry { counted: 1, .. }
            ));
            assert!(matches!(
                counts.after_failure(cause, pool, 0),
                BootDecision::Retry { counted: 2, .. }
            ));
            assert_eq!(
                counts.after_failure(cause, pool, 0),
                BootDecision::Exhausted {
                    attempts: CHILD_BOOT_ATTEMPTS,
                    last: LastRecord::AttemptFailed,
                },
                "{cause}"
            );
        }
    }
}

/// The three failures of `cause` on `pool`: two counted retries, then the
/// pool fails.
fn assert_counts_to_the_bound(cause: BootFailureCause, pool: PoolAtFailure) {
    let mut counts = BootCounts::default();
    assert!(
        matches!(
            counts.after_failure(cause, pool, 0),
            BootDecision::Retry { counted: 1, .. }
        ),
        "{cause}"
    );
    assert!(
        matches!(
            counts.after_failure(cause, pool, 0),
            BootDecision::Retry { counted: 2, .. }
        ),
        "{cause}"
    );
    assert_eq!(
        counts.after_failure(cause, pool, 0),
        BootDecision::Exhausted {
            attempts: CHILD_BOOT_ATTEMPTS,
            last: LastRecord::AttemptFailed,
        },
        "{cause}"
    );
}

/// An isolated slot whose pool setup fails, or whose ready frame does not
/// come in time, while only a shared child serves: the serving child has
/// other settings (the pool of its kind), so the cause repeats, counts each
/// attempt, and the third failure fails the pool. A worker whose isolated
/// class is broken fails where its supervisor sees it.
#[test]
fn a_pool_setup_or_ready_miss_counts_when_only_a_child_of_another_class_serves() {
    for cause in [
        BootFailureCause::ChildPoolSetupFailed,
        BootFailureCause::NotReadyInTime,
    ] {
        assert_counts_to_the_bound(cause, POOL_SERVING_ANOTHER_CLASS_ONLY);
    }
}

/// At the first start these causes repeat also while a child of the same
/// class is ready: a deploy that breaks a class reports no start, as for an
/// outside kill.
#[test]
fn a_pool_setup_or_ready_miss_counts_at_the_first_start() {
    for cause in [
        BootFailureCause::ChildPoolSetupFailed,
        BootFailureCause::NotReadyInTime,
    ] {
        assert_counts_to_the_bound(cause, POOL_SERVING_AT_START);
    }
}

#[test]
fn an_outside_kill_is_spared_only_while_another_child_serves() {
    let killed_before_ready = BootFailureCause::LostBeforeReady {
        loss: LossCause::ChildDied,
        exit: killed(),
    };
    let mut counts = BootCounts::default();
    for kills in 1..=12_u32 {
        assert_eq!(
            counts.after_failure(killed_before_ready, POOL_SERVING, 0),
            BootDecision::OutsideKillSpared {
                kills_in_a_row: kills,
                wait: outside_kill_delay(kills),
            }
        );
    }
    let mut at_start = BootCounts::default();
    assert!(matches!(
        at_start.after_failure(killed_before_ready, POOL_ALONE_AT_START, 0),
        BootDecision::Retry { counted: 1, .. }
    ));
    let mut no_other = BootCounts::default();
    let no_other_child = PoolAtFailure {
        first_generation_in: true,
        another_child_serves: false,
        another_child_of_its_class_serves: false,
        every_other_slot_down: true,
    };
    assert!(matches!(
        no_other.after_failure(killed_before_ready, no_other_child, 0),
        BootDecision::Retry { counted: 1, .. }
    ));
}

/// The worker itself kills a booting child that broke the protocol, closed
/// its channel or did not take its init frame. The exit is the same `SIGKILL`
/// as after a kill from outside, but the cause is the child's: it counts,
/// also while another child serves.
#[test]
fn the_kill_of_a_booting_child_by_its_worker_is_no_outside_kill() {
    for loss in [
        LossCause::ProtocolViolation,
        LossCause::ChannelLost,
        LossCause::KilledByParent,
    ] {
        let mut counts = BootCounts::default();
        let cause = BootFailureCause::LostBeforeReady {
            loss,
            exit: killed(),
        };
        let decision = counts.after_failure(cause, POOL_SERVING, 0);
        assert!(
            matches!(decision, BootDecision::Retry { counted: 1, .. }),
            "{loss}: {decision:?}"
        );
    }
}

#[test]
fn waits_grow_and_stay_bounded() {
    let down: Vec<u64> = (1..=9_u32)
        .map(|boots| slot_down_delay(NonZeroU32::new(boots).unwrap()).as_secs())
        .collect();
    assert_eq!(down, vec![1, 2, 4, 8, 16, 32, 60, 60, 60]);
    assert_eq!(outside_kill_delay(1), Duration::from_millis(500));
    assert_eq!(outside_kill_delay(4), Duration::from_secs(2));
    assert_eq!(outside_kill_delay(10), Duration::from_secs(5));
    assert_eq!(outside_kill_delay(u32::MAX), Duration::from_secs(5));
}

#[test]
fn the_mailbox_holds_six_frames_per_seat_and_two() {
    assert_eq!(MailboxBound::for_seats(NonZeroUsize::MIN).get(), 8);
    assert_eq!(
        MailboxBound::for_seats(NonZeroUsize::new(16).unwrap()).get(),
        98
    );
    assert_eq!(
        MailboxBound::for_seats(NonZeroUsize::new(1000).unwrap()).get(),
        6002
    );
}

// ---------------------------------------------------------------------------
// Real children through the spawner thread
// ---------------------------------------------------------------------------

/// A bash child. The spawner appends the socket descriptor and the
/// worker pid, so the script reads the descriptor as `$0`.
fn shell(script: &str) -> ChildCommand {
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into()],
    }
}

const TEST_WAIT: Duration = Duration::from_secs(10);

/// The buffer size that a request of [`SOCKET_BUFFER_BYTES`] gets for
/// `option`. Linux caps the request at `net.core.wmem_max` (send) or
/// `net.core.rmem_max` (receive) and reports twice what it keeps.
#[cfg(target_os = "linux")]
fn granted_buffer_bytes(option: libc::c_int) -> libc::c_int {
    let limit_file = match option {
        libc::SO_SNDBUF => "/proc/sys/net/core/wmem_max",
        libc::SO_RCVBUF => "/proc/sys/net/core/rmem_max",
        other => panic!("socket option {other} is not a buffer size"),
    };
    let limit: libc::c_int = std::fs::read_to_string(limit_file)
        .unwrap_or_else(|error| panic!("read {limit_file}: {error}"))
        .trim()
        .parse()
        .unwrap_or_else(|error| panic!("parse {limit_file}: {error}"));
    SOCKET_BUFFER_BYTES.min(limit)
}

/// The buffer size that a request of [`SOCKET_BUFFER_BYTES`] gets for
/// `option`. Other systems (macOS: `kern.ipc.maxsockbuf`) refuse a request
/// over their limit and the socket pair fails, so a spawned child has the
/// whole request.
#[cfg(not(target_os = "linux"))]
fn granted_buffer_bytes(_option: libc::c_int) -> libc::c_int {
    SOCKET_BUFFER_BYTES
}

fn stop(spawner: Spawner) {
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
}

#[tokio::test]
async fn the_spawner_reaps_a_child_and_publishes_its_exit() {
    let spawner = Spawner::start().unwrap();
    let mut child = spawner.handle().spawn(shell("exit 3")).await.unwrap();
    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::ExitedWith(3))
    );
    assert_eq!(
        spawner.handle().kill_session(child.id).await,
        KillOutcome::SessionGone
    );
    stop(spawner);
}

#[tokio::test]
async fn the_child_gets_its_socket_end_and_the_buffer_sizes() {
    let spawner = Spawner::start().unwrap();
    let mut child = spawner
        .handle()
        .spawn(shell(r#"printf hi >&"$0""#))
        .await
        .unwrap();
    for option in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
        let size = socket::buffer_size(child.socket.as_raw_fd(), option).unwrap();
        let granted = granted_buffer_bytes(option);
        assert!(
            size >= granted,
            "option {option}: {size}, granted {granted}"
        );
    }
    child.socket.set_read_timeout(Some(TEST_WAIT)).unwrap();
    let mut text = String::new();
    child.socket.read_to_string(&mut text).unwrap();
    assert_eq!(text, "hi");
    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::ExitedWith(0))
    );
    stop(spawner);
}

/// Set only in the process that the standard stream tests start: the name
/// of its [`ProbeForm`].
const STANDARD_STREAMS_PROBE_ENV: &str = "PERENNIAL_TEST_SPAWNER_STANDARD_STREAMS_PROBE";
const STANDARD_STREAMS_PROBE_TEST: &str =
    "worker::executor::supervisor::tests::standard_streams_probe";
/// The lines that the child of the probe writes to its standard output and
/// to its standard error.
const CHILD_STDOUT_LINE: &str = "the child wrote this line to its standard output";
const CHILD_STDERR_LINE: &str = "the child wrote this line to its standard error";

/// What the probe process does to its standard streams before it starts
/// the spawner, and the child that it spawns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeForm {
    /// The streams as a Python or a Rust worker has them: close-on-exec
    /// clear.
    FlagsClear,
    /// fds 0, 1 and 2 close-on-exec, as Node sets them at its start.
    CloseOnExec,
    /// The probe started with fd 1 closed; a pipe takes number 1 before the
    /// spawner starts.
    StdoutClosedAtStart,
    /// The probe started with fd 1 open; another pipe takes number 1 before
    /// the spawner starts.
    StdoutReplacedAfterLoad,
}

impl ProbeForm {
    fn name(self) -> &'static str {
        match self {
            Self::FlagsClear => "flags-clear",
            Self::CloseOnExec => "close-on-exec",
            Self::StdoutClosedAtStart => "stdout-closed-at-start",
            Self::StdoutReplacedAfterLoad => "stdout-replaced-after-load",
        }
    }

    fn of_name(name: &str) -> Self {
        match name {
            "flags-clear" => Self::FlagsClear,
            "close-on-exec" => Self::CloseOnExec,
            "stdout-closed-at-start" => Self::StdoutClosedAtStart,
            "stdout-replaced-after-load" => Self::StdoutReplacedAfterLoad,
            other => panic!("unknown probe form {other}"),
        }
    }

    /// The child of the probe. It exits 10 when its standard input is
    /// closed, 11 when it reads a line there (the input is not
    /// `/dev/null`), 20 when its standard output is not `/dev/null` and the
    /// form requires it, 12 or 13 when a write to its standard output or
    /// standard error fails, else 0.
    fn child(self) -> ChildCommand {
        let stdout_check = match self {
            Self::FlagsClear | Self::CloseOnExec => "",
            Self::StdoutClosedAtStart | Self::StdoutReplacedAfterLoad => {
                "[ /dev/fd/1 -ef /dev/null ] || exit 20\n"
            }
        };
        shell(&format!(
            r#"( exec 3<&0 ) 2>/dev/null || exit 10
if IFS= read -r _; then exit 11; fi
{stdout_check}printf '%s\n' '{CHILD_STDOUT_LINE}' || exit 12
printf '%s\n' '{CHILD_STDERR_LINE}' >&2 || exit 13
exit 0"#
        ))
    }
}

/// Set close-on-exec on the open descriptor `fd` of this process.
fn mark_close_on_exec(fd: libc::c_int) {
    // SAFETY: fcntl with integer arguments.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    assert_ne!(
        flags,
        -1,
        "F_GETFD of {fd}: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: as above.
    let set = unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) };
    assert_ne!(
        set,
        -1,
        "F_SETFD of {fd}: {}",
        std::io::Error::last_os_error()
    );
}

/// Put the write end of a new pipe at number 1: the descriptor at number 1
/// when the child starts, which is not the stream of the probe at load.
///
/// The read end stays open to the end of the probe process, and nothing
/// reads it: the test harness writes its result lines to number 1 after the
/// probe body, and a write to a pipe with no open read end fails with
/// `EPIPE`, which fails the probe. With number 1 closed at the start
/// ([`ProbeForm::StdoutClosedAtStart`]), `pipe` gives the read end number 1,
/// so a duplicate of the read end above number 2 is made before the `dup2`
/// replaces number 1.
fn pipe_on_stdout() {
    // The ends stay open for the whole process, as raw numbers: the probe exits when it is done.
    let (read_end, write_end) = std::io::pipe().expect("a pipe");
    let ends = [
        std::os::fd::IntoRawFd::into_raw_fd(read_end),
        std::os::fd::IntoRawFd::into_raw_fd(write_end),
    ];
    // SAFETY: fcntl with integer arguments.
    let kept_read_end =
        unsafe { libc::fcntl(ends[0], libc::F_DUPFD_CLOEXEC, libc::STDERR_FILENO + 1) };
    assert_ne!(
        kept_read_end,
        -1,
        "F_DUPFD_CLOEXEC: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: dup2 with integer arguments.
    let placed = unsafe { libc::dup2(ends[1], libc::STDOUT_FILENO) };
    assert_ne!(placed, -1, "dup2: {}", std::io::Error::last_os_error());
}

/// What the probe of `form` does to its streams before the spawner starts.
fn prepare_streams(form: ProbeForm) {
    match form {
        ProbeForm::FlagsClear => {}
        ProbeForm::CloseOnExec => {
            for fd in [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO] {
                mark_close_on_exec(fd);
            }
        }
        ProbeForm::StdoutClosedAtStart | ProbeForm::StdoutReplacedAfterLoad => pipe_on_stdout(),
    }
}

/// The body of the probe process: it prepares its streams for its form,
/// starts the spawner, spawns the child of the form and checks that it
/// exits 0. The streams are of the whole process, so only this process
/// changes them. Without [`STANDARD_STREAMS_PROBE_ENV`] it returns at once.
#[tokio::test]
async fn standard_streams_probe() {
    let Some(name) = std::env::var_os(STANDARD_STREAMS_PROBE_ENV) else {
        return;
    };
    let form = ProbeForm::of_name(name.to_str().expect("a form name"));
    prepare_streams(form);
    let spawner = Spawner::start().unwrap();
    let mut child = spawner.handle().spawn(form.child()).await.unwrap();
    assert_eq!(wait_for_exit(&mut child.exit, TEST_WAIT).await, exited(0));
    stop(spawner);
}

/// In the forked probe before `exec`: close fd 1, so that the probe starts
/// with no standard output.
fn close_stdout() -> std::io::Result<()> {
    // SAFETY: close with an integer argument.
    match unsafe { libc::close(libc::STDOUT_FILENO) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

/// Run the probe of `form` with pipes as its standard output and standard
/// error (fd 1 closed for [`ProbeForm::StdoutClosedAtStart`]), and require
/// its success. Gives the text of the two pipes.
fn run_streams_probe(form: ProbeForm) -> (String, String) {
    let mut command = std::process::Command::new(std::env::current_exe().expect("the test binary"));
    command
        .args([
            "--exact",
            STANDARD_STREAMS_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(STANDARD_STREAMS_PROBE_ENV, form.name())
        .stdin(std::process::Stdio::null());
    match form {
        ProbeForm::StdoutClosedAtStart => {
            // SAFETY: the hook runs in the forked probe before `exec` and
            // calls only close.
            unsafe {
                command.pre_exec(close_stdout);
            }
        }
        ProbeForm::FlagsClear | ProbeForm::CloseOnExec | ProbeForm::StdoutReplacedAfterLoad => {}
    }
    let output = command.output().expect("the probe process runs");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        output.status.success(),
        "the probe {form:?} failed ({}).\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status,
    );
    (stdout, stderr)
}

/// A worker whose fds 1 and 2 are open with close-on-exec clear, as a
/// Python or a Rust worker has them: a child writes to both, as before.
#[test]
fn a_child_writes_to_the_standard_streams_of_the_worker() {
    let (stdout, stderr) = run_streams_probe(ProbeForm::FlagsClear);
    assert!(stdout.contains(CHILD_STDOUT_LINE), "stdout:\n{stdout}");
    assert!(stderr.contains(CHILD_STDERR_LINE), "stderr:\n{stderr}");
}

/// A worker whose runtime marked fds 0, 1 and 2 close-on-exec (Node): a
/// child still writes to its stdout and stderr, and reads `/dev/null`.
#[test]
fn a_child_gets_the_standard_streams_that_the_worker_marked_close_on_exec() {
    let (stdout, stderr) = run_streams_probe(ProbeForm::CloseOnExec);
    assert!(stdout.contains(CHILD_STDOUT_LINE), "stdout:\n{stdout}");
    assert!(stderr.contains(CHILD_STDERR_LINE), "stderr:\n{stderr}");
}

/// A worker that started with fd 1 closed, and holds a pipe at number 1
/// when the child starts: the child's fd 1 is `/dev/null`, not the pipe;
/// its fd 2 is the worker's stderr.
#[test]
fn a_worker_that_started_with_fd_1_closed_gives_its_children_dev_null() {
    let (_stdout, stderr) = run_streams_probe(ProbeForm::StdoutClosedAtStart);
    assert!(stderr.contains(CHILD_STDERR_LINE), "stderr:\n{stderr}");
}

/// A worker whose fd 1 holds another file when the spawner starts than when
/// the process loaded the core: the child's fd 1 is `/dev/null`, not the new
/// file, and the line reaches neither the old stream nor the new one.
#[test]
fn a_worker_whose_fd_1_is_another_file_than_at_load_gives_its_children_dev_null() {
    let (stdout, stderr) = run_streams_probe(ProbeForm::StdoutReplacedAfterLoad);
    assert!(!stdout.contains(CHILD_STDOUT_LINE), "stdout:\n{stdout}");
    assert!(stderr.contains(CHILD_STDERR_LINE), "stderr:\n{stderr}");
}

/// One descriptor of a process: its number and the target of its
/// `/proc/<pid>/fd` entry, for example `pipe:[4026]`.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct HeldDescriptor {
    number: std::os::fd::RawFd,
    target: std::path::PathBuf,
}

/// The descriptors of `pid`, from `/proc/<pid>/fd`. A descriptor that
/// closes between the listing and the read of its entry is left out: the
/// process does not hold it any more.
#[cfg(target_os = "linux")]
fn held_descriptors(pid: ProcessId) -> Vec<HeldDescriptor> {
    let folder = format!("/proc/{}/fd", pid.get());
    let entries =
        std::fs::read_dir(&folder).unwrap_or_else(|error| panic!("list {folder}: {error}"));
    let mut held = Vec::new();
    for entry in entries {
        let entry = entry.unwrap_or_else(|error| panic!("list {folder}: {error}"));
        let number: std::os::fd::RawFd = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok())
            .unwrap_or_else(|| panic!("{folder} has the entry {:?}", entry.file_name()));
        match std::fs::read_link(entry.path()) {
            Ok(target) => held.push(HeldDescriptor { number, target }),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("read {}: {error}", entry.path().display()),
        }
    }
    held
}

/// The waker socket pair of the spawner is close-on-exec, so a child does not
/// hold it. The child keeps its socket end across `exec` on purpose; that
/// end in the listing shows that the listing has the descriptors a child
/// kept.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_child_does_not_hold_the_waker_pipe_of_the_spawner() {
    let spawner = Spawner::start().unwrap();
    let waker: Vec<std::path::PathBuf> = spawner
        .waker_descriptors()
        .iter()
        .map(|fd| std::fs::read_link(format!("/proc/self/fd/{fd}")).unwrap())
        .collect();
    let child = spawner
        .handle()
        .spawn(shell(
            r#"echo "$0" >&"$0"; dd bs=1 count=1 <&"$0" >/dev/null 2>&1; exit 8"#,
        ))
        .await
        .unwrap();
    child.socket.set_read_timeout(Some(TEST_WAIT)).unwrap();
    let mut line = String::new();
    std::io::BufRead::read_line(&mut std::io::BufReader::new(&child.socket), &mut line).unwrap();
    let socket_end: std::os::fd::RawFd = line.trim().parse().unwrap();

    let held = held_descriptors(child.pid);

    assert!(
        held.iter().any(|descriptor| descriptor.number == socket_end
            && descriptor.target.to_string_lossy().starts_with("socket:[")),
        "the child does not hold its socket end {socket_end}: {held:?}"
    );
    let waker_held: Vec<&HeldDescriptor> = held
        .iter()
        .filter(|descriptor| waker.contains(&descriptor.target))
        .collect();
    assert!(
        waker_held.is_empty(),
        "the child holds the waker socket pair {waker:?}: {waker_held:?}"
    );
    let SpawnedChild {
        socket, mut exit, ..
    } = child;
    drop(socket);
    assert_eq!(wait_for_exit(&mut exit, TEST_WAIT).await, exited(8));
    stop(spawner);
}

#[tokio::test]
async fn a_program_that_does_not_exist_is_a_spawn_failure() {
    let spawner = Spawner::start().unwrap();
    let command = ChildCommand {
        program: "/nonexistent/perennial-child".into(),
        args: Vec::new(),
    };
    assert!(matches!(
        spawner.handle().spawn(command).await,
        Err(SpawnError::SpawnFailed { .. })
    ));
    stop(spawner);
}

/// Whether `pid` is gone or a zombie that no one reaps yet.
fn process_ended(pid: libc::pid_t) -> bool {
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

#[tokio::test]
async fn a_kill_reaches_the_subprocesses_of_the_child() {
    let spawner = Spawner::start().unwrap();
    let mut child = spawner
        .handle()
        .spawn(shell(r#"sleep 60 & echo $! >&"$0"; wait"#))
        .await
        .unwrap();
    child.socket.set_read_timeout(Some(TEST_WAIT)).unwrap();
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    while byte[0] != b'\n' {
        assert_eq!(child.socket.read(&mut byte).unwrap(), 1);
        line.push(byte[0]);
    }
    let grandchild: libc::pid_t = String::from_utf8(line).unwrap().trim().parse().unwrap();
    assert_eq!(
        spawner.handle().kill_session(child.id).await,
        KillOutcome::Sent
    );
    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL))
    );
    let mut ended = false;
    for _ in 0..100 {
        ended = process_ended(grandchild);
        if ended {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ended, "the subprocess {grandchild} outlived the kill");
    stop(spawner);
}

/// Read one line of a pid that a child wrote to its socket.
fn read_pid_line(socket: &mut std::os::unix::net::UnixStream) -> libc::pid_t {
    socket.set_read_timeout(Some(TEST_WAIT)).unwrap();
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    while byte[0] != b'\n' {
        assert_eq!(socket.read(&mut byte).unwrap(), 1);
        line.push(byte[0]);
    }
    String::from_utf8(line).unwrap().trim().parse().unwrap()
}

/// Python `ChildProcess.kill_group`: the kill of a reaped child still
/// reaches the subprocesses left in its session.
#[tokio::test]
async fn a_kill_after_the_reap_reaches_the_subprocesses_left_in_the_session() {
    let spawner = Spawner::start().unwrap();
    let mut child = spawner
        .handle()
        .spawn(shell(r#"sleep 60 & echo $! >&"$0"; exit 0"#))
        .await
        .unwrap();
    let grandchild = read_pid_line(&mut child.socket);
    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::ExitedWith(0))
    );
    assert!(!process_ended(grandchild));

    assert_eq!(
        spawner.handle().kill_session(child.id).await,
        KillOutcome::SentToReapedSession
    );

    let mut ended = false;
    for _ in 0..100 {
        ended = process_ended(grandchild);
        if ended {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ended, "the subprocess {grandchild} outlived the kill");
    stop(spawner);
}

/// A kill of a reaped child whose pid a live child of the spawner holds
/// sends no signal: the live child keeps running.
#[tokio::test]
async fn a_kill_after_the_reap_refuses_a_pid_that_a_live_child_holds() {
    let spawner = Spawner::start().unwrap();
    let mut live = spawner
        .handle()
        .spawn(shell("exec sleep 60"))
        .await
        .unwrap();
    let reaped = ChildId::reaped_child_with_pid(live.pid);

    assert_eq!(
        spawner.handle().kill_session(reaped).await,
        KillOutcome::PidReused
    );

    assert_eq!(
        wait_for_exit(&mut live.exit, Duration::from_millis(500)).await,
        ChildExit::ExitUnknown
    );
    assert_eq!(
        spawner.handle().kill_session(live.id).await,
        KillOutcome::Sent
    );
    assert_eq!(wait_for_exit(&mut live.exit, TEST_WAIT).await, killed());
    stop(spawner);
}

/// Python `TestKillBeforeSession::test_a_reaped_child_is_left_alone`: the
/// kill of a reaped child signals its session only, never the bare pid. A
/// process outside the spawner that holds the pid and leads no session
/// keeps running.
#[tokio::test]
async fn a_kill_after_the_reap_leaves_a_process_that_holds_the_pid_alone() {
    let spawner = Spawner::start().unwrap();
    let mut holder = std::process::Command::new("/bin/sh")
        .args(["-c", "exec sleep 60"])
        .spawn()
        .unwrap();
    let reaped = ChildId::reaped_child_with_pid(ProcessId::new(holder.id()).unwrap());

    assert_eq!(
        spawner.handle().kill_session(reaped).await,
        KillOutcome::SessionGone
    );

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(holder.try_wait().unwrap().is_none());
    holder.kill().unwrap();
    let _status = holder.wait().unwrap();
    stop(spawner);
}

async fn channel(spawner: &Spawner, script: &str) -> ChildChannel {
    let spawned = spawner.handle().spawn(shell(script)).await.unwrap();
    ChildChannel::attach(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
    )
    .unwrap()
}

fn ready_frame() -> ChildFrame {
    ChildFrame::Ready(ReadyFrame {
        pid: pid(),
        rss: RssReading::Unreadable,
    })
}

#[tokio::test]
async fn a_frame_from_the_child_is_delivered() {
    let spawner = Spawner::start().unwrap();
    let mut child = channel(&spawner, r#"exec cat <&"$0" >&"$0""#).await;
    let bytes = encode_child_frame(&ready_frame()).unwrap().to_bytes();
    child.send_raw(&bytes).await.unwrap();
    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Frame(ready_frame())
    );
    assert_eq!(
        child.await_frame(Some(Duration::from_millis(50))).await,
        FrameWait::Expired
    );
    assert_eq!(child.kill_for_caller().await, KillOutcome::Sent);
    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Lost(ChildLost {
            cause: LossCause::KilledByParent,
            exit: killed(),
            partial: PartialFrame::NoneAtHand,
            pid: child.pid(),
        })
    );
    let _ = child.dispose().await;
    stop(spawner);
}

/// A complete frame wins over the death that follows it.
#[tokio::test]
async fn a_frame_written_before_the_exit_wins() {
    let spawner = Spawner::start().unwrap();
    let bytes = encode_child_frame(&ready_frame()).unwrap().to_bytes();
    let script = format!(
        r#"dd bs=1 count={} <&"$0" 2>/dev/null >&"$0"; exit 0"#,
        bytes.len()
    );
    let mut child = channel(&spawner, &script).await;
    child.send_raw(&bytes).await.unwrap();
    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Frame(ready_frame())
    );
    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Lost(ChildLost {
            cause: LossCause::ChildDied,
            exit: exited(0),
            partial: PartialFrame::NoneAtHand,
            pid: child.pid(),
        })
    );
    let _ = child.dispose().await;
    stop(spawner);
}

#[tokio::test]
async fn a_death_with_no_frame_is_a_loss() {
    let spawner = Spawner::start().unwrap();
    let mut child = channel(&spawner, "exit 5").await;
    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Lost(ChildLost {
            cause: LossCause::ChildDied,
            exit: exited(5),
            partial: PartialFrame::NoneAtHand,
            pid: child.pid(),
        })
    );
    let _ = child.dispose().await;
    stop(spawner);
}

#[tokio::test]
async fn a_header_over_the_bounds_kills_the_child() {
    let spawner = Spawner::start().unwrap();
    let script =
        r#"printf '\000\000\000\001\000\000\000\000\000\000\000\000x' >&"$0"; exec sleep 60"#;
    let mut child = channel(&spawner, script).await;
    match child.await_frame(Some(TEST_WAIT)).await {
        FrameWait::Lost(lost) => {
            assert_eq!(lost.cause, LossCause::ProtocolViolation);
            assert_eq!(lost.exit, killed());
        }
        other => panic!("expected a loss, got {other:?}"),
    }
    let _ = child.dispose().await;
    stop(spawner);
}

#[tokio::test]
async fn an_eof_with_a_live_child_kills_it_after_the_grace() {
    let spawner = Spawner::start().unwrap();
    let mut child = channel(&spawner, r#"eval "exec $0>&-"; exec sleep 60"#).await;
    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Lost(ChildLost {
            cause: LossCause::ChannelLost,
            exit: killed(),
            partial: PartialFrame::NoneAtHand,
            pid: child.pid(),
        })
    );
    let _ = child.dispose().await;
    stop(spawner);
}

/// The slot of the child drops its wait for a frame and starts it again, each
/// time long before the grace of a closed channel passes. The grace counts from
/// the first wait that saw the channel closed, so the child is killed and lost
/// all the same.
#[tokio::test]
async fn a_wait_that_starts_again_does_not_start_the_grace_of_a_closed_channel_again() {
    let spawner = Spawner::start().unwrap();
    let mut child = channel(&spawner, r#"eval "exec $0>&-"; exec sleep 60"#).await;

    let lost = tokio::time::timeout(TEST_WAIT, async {
        loop {
            let wait = child.await_frame(None);
            let waited = tokio::time::timeout(CHANNEL_LOST_GRACE / 10, wait).await;
            if let Ok(FrameWait::Lost(lost)) = waited {
                return lost;
            }
        }
    })
    .await
    .expect("the grace of the closed channel ends");

    assert_eq!(lost.exit, killed());
    let _ = child.dispose().await;
    stop(spawner);
}

/// The child wrote a frame and closed its socket before the worker sends it a
/// notice. The notice is no failure, and the next wait gives the frame.
#[tokio::test]
async fn a_notice_to_a_child_that_closed_its_socket_is_no_failure() {
    use crate::worker::executor::protocol::{CancelRunCause, CancelTarget, ParentFrame};
    let spawner = Spawner::start().unwrap();
    let bytes = encode_child_frame(&ready_frame()).unwrap().to_bytes();
    let script = format!(
        r#"dd bs=1 count={} <&"$0" 2>/dev/null >&"$0"; exit 0"#,
        bytes.len()
    );
    let mut child = channel(&spawner, &script).await;
    child.send_raw(&bytes).await.unwrap();
    assert_eq!(child.wait_exit(TEST_WAIT).await, exited(0));

    let notice = ParentFrame::CancelRun {
        target: CancelTarget::Isolated {
            task_id: uuid::Uuid::from_u128(1),
        },
        cause: CancelRunCause::WorkerDraining,
    };
    assert_eq!(child.send_notice(&notice).await, Ok(()));

    assert_eq!(
        child.await_frame(Some(TEST_WAIT)).await,
        FrameWait::Frame(ready_frame())
    );
    let _ = child.dispose().await;
    stop(spawner);
}

#[tokio::test]
async fn retire_sends_the_stop_frame_and_waits_for_the_exit() {
    let spawner = Spawner::start().unwrap();
    // Reads the stop frame, then exits by itself.
    let obeys = channel(
        &spawner,
        r#"dd bs=1 count=27 <&"$0" >/dev/null 2>&1; exit 0"#,
    )
    .await;
    assert_eq!(obeys.retire().await, exited(0));
    stop(spawner);
}

/// A channel dropped before its disposal (its slot task panicked or was
/// aborted) kills its child, as Python's `_clear_slot` does.
#[tokio::test]
async fn a_dropped_channel_kills_its_child() {
    let spawner = Spawner::start().unwrap();
    let child = channel(&spawner, "exec sleep 60").await;
    let mut exit = child.exit_watch();

    drop(child);

    assert_eq!(wait_for_exit(&mut exit, TEST_WAIT).await, killed());
    stop(spawner);
}

/// Spawns a child whose socket reader waits on `gate`, waits until the child
/// is already reaped, starts `await_frame`, holds the reader past the old
/// `3 × 20 ms = 60 ms` quiet-pass cut, then releases the reader and asserts
/// that `expected` wins over the exit.
async fn assert_frame_wins_with_delayed_reader(expected: ChildFrame, exit_code: i32) {
    let spawner = Spawner::start().unwrap();
    let bytes = encode_child_frame(&expected).unwrap().to_bytes();
    let script = format!(
        r#"dd bs=1 count={} <&"$0" 2>/dev/null >&"$0"; exit {exit_code}"#,
        bytes.len()
    );
    let spawned = spawner.handle().spawn(shell(&script)).await.unwrap();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let mut child = ChildChannel::attach_with_reader_gate_for_test(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
        release_rx,
    )
    .unwrap();
    let mut exit_watch = child.exit_watch();
    child.send_raw(&bytes).await.unwrap();
    assert_eq!(
        wait_for_exit(&mut exit_watch, TEST_WAIT).await,
        exited(exit_code)
    );
    let waiting = tokio::spawn(async move {
        let got = child.await_frame(Some(TEST_WAIT)).await;
        (got, child)
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let _released = release_tx.send(());
    let (got, child) = waiting.await.unwrap();
    assert_eq!(got, FrameWait::Frame(expected));
    let _ = child.dispose().await;
    stop(spawner);
}

#[tokio::test]
async fn a_boot_failed_frame_wins_over_exit_when_the_reader_is_delayed_past_60_ms() {
    let boot_failed = ChildFrame::BootFailed(BootFailedFrame {
        cause: ReportedBootCause::ChildPoolSetupFailed,
        error_name: BootErrorName::cut("OperationalError"),
        detail: BootDetail::cut("connection refused"),
    });
    assert_frame_wins_with_delayed_reader(boot_failed, 75).await;
}

#[tokio::test]
async fn a_result_frame_wins_over_exit_when_the_reader_is_delayed_past_60_ms() {
    let started = chrono::DateTime::from_timestamp(0, 0).expect("epoch");
    let result = ChildFrame::Result(crate::worker::executor::protocol::ResultFrame {
        task_id: uuid::Uuid::from_u128(1),
        end: crate::worker::executor::protocol::RunEnd::Result(
            crate::worker::executor::protocol::ReportedResult::of_envelope_text(
                r#"{"__h_task_result__":true,"ok":1,"err":null}"#,
            ),
        ),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: started,
        },
        rss: RssReading::Unreadable,
        task_loop: crate::worker::executor::protocol::NoLeftWork::NoTaskLoop,
        child:
            perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame::ServesOn,
    });
    assert_frame_wins_with_delayed_reader(result, 0).await;
}

/// A closed channel whose child dies by itself while the kill runs is a
/// death of the child: a reaped child at the kill, an exit code, or a
/// signal death found after the kill. The parent's kill mark still names a
/// kill by the parent.
#[test]
fn a_closed_channel_reports_how_the_child_died() {
    use super::channel::channel_lost_cause;

    let cases = [
        (
            KillMark::KilledByParent,
            KillOutcome::Sent,
            killed(),
            LossCause::KilledByParent,
        ),
        (
            KillMark::NotKilled,
            KillOutcome::SentToReapedSession,
            exited(1),
            LossCause::ChildDied,
        ),
        (
            KillMark::NotKilled,
            KillOutcome::SessionGone,
            ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGSEGV)),
            LossCause::ChildDied,
        ),
        (
            KillMark::NotKilled,
            KillOutcome::PidReused,
            ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
            LossCause::ChildDied,
        ),
        (
            KillMark::NotKilled,
            KillOutcome::Sent,
            exited(1),
            LossCause::ChildDied,
        ),
        (
            KillMark::NotKilled,
            KillOutcome::Sent,
            killed(),
            LossCause::ChannelLost,
        ),
        (
            KillMark::NotKilled,
            KillOutcome::NotPermitted,
            ChildExit::ExitUnknown,
            LossCause::ChannelLost,
        ),
    ];
    for (mark, kill, exit, expected) in cases {
        assert_eq!(
            channel_lost_cause(mark, kill, exit),
            expected,
            "{mark:?} {kill:?} {exit:?}"
        );
    }
}

/// A child that closes its socket and then dies by itself while the kill
/// of its closed channel waits: the loss is the death of a child, with its
/// reaped exit. A test gate holds the kill after the grace passed until the
/// spawner has published the exit, so host load decides nothing.
#[tokio::test]
async fn a_death_after_a_closed_channel_and_the_grace_reports_the_child_died() {
    let spawner = Spawner::start().unwrap();
    let script = r#"eval "exec $0>&-"; sleep 0.6; exit 1"#;
    let spawned = spawner.handle().spawn(shell(script)).await.unwrap();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let mut child = ChildChannel::attach_with_past_grace_gate_for_test(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
        release_rx,
    )
    .unwrap();
    let mut exit_watch = child.exit_watch();
    let waiting = tokio::spawn(async move {
        let got = child.await_frame(Some(TEST_WAIT)).await;
        (got, child)
    });
    assert_eq!(wait_for_exit(&mut exit_watch, TEST_WAIT).await, exited(1));
    let _released = release_tx.send(());
    let (got, child) = waiting.await.unwrap();
    assert_eq!(
        got,
        FrameWait::Lost(ChildLost {
            cause: LossCause::ChildDied,
            exit: exited(1),
            partial: PartialFrame::NoneAtHand,
            pid: child.pid(),
        })
    );
    let _ = child.dispose().await;
    stop(spawner);
}

/// The drain deadline is counted once from the observed exit: returning a
/// frame after the exit does not move the bound.
#[tokio::test(start_paused = true)]
async fn the_drain_deadline_is_counted_once_from_the_observed_exit() {
    let mut drain = super::channel::DrainDeadline::default();
    drain.observed();
    let first = drain.until();
    tokio::time::advance(super::channel::DRAIN_DEADLINE / 2).await;
    assert_eq!(drain.until(), first);
    tokio::time::advance(super::channel::DRAIN_DEADLINE / 2 + Duration::from_millis(1)).await;
    assert_eq!(drain.until(), first);
}
