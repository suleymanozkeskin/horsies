//! One child process: how its exit reads and is
//! described, the arguments it gets, a frame that reaches it whole, and a
//! frame cut by its death.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::channel::JOINED_WRITE_BODY_BYTES;
use super::*;
use crate::worker::executor::protocol::{
    encode_child_frame, encode_parent_frame, ChildFrame, IsolatedWork, ParentFrame, ProcessId,
    ReadyFrame, RunFrame, TaskInputText,
};
use perennial_core_model::core::reported_work::RssReading;

const TEST_WAIT: Duration = Duration::from_secs(10);

fn shell(script: &str) -> ChildCommand {
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into()],
    }
}

/// A file path of one test in the temporary directory of the OS.
fn test_file(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("perennial-{name}-{}", Uuid::new_v4().simple()))
}

/// Python `TestExitDescription::test_returncode`: an exit status reads as
/// the exit code, or as the signal that ended the child.
#[test]
fn a_wait_status_reads_as_an_exit_code_or_a_signal() {
    assert_eq!(
        ReapedExit::from_wait_status(0),
        Some(ReapedExit::ExitedWith(0))
    );
    assert_eq!(
        ReapedExit::from_wait_status(3 << 8),
        Some(ReapedExit::ExitedWith(3))
    );
    assert_eq!(
        ReapedExit::from_wait_status(libc::SIGKILL),
        Some(ReapedExit::KilledBySignal(libc::SIGKILL))
    );
}

/// Python `TestExitDescription::test_text_names_the_signal`,
/// `::test_text_for_an_unknown_signal_number`, `::test_text_for_an_exit_code`,
/// `::test_text_for_an_unknown_exit`.
#[test]
fn an_exit_is_described_by_its_code_or_its_signal() {
    assert_eq!(
        ReapedExit::KilledBySignal(libc::SIGSEGV).to_string(),
        format!("signal {} (SIGSEGV)", libc::SIGSEGV)
    );
    assert_eq!(ReapedExit::KilledBySignal(250).to_string(), "signal 250");
    assert_eq!(ReapedExit::ExitedWith(2).to_string(), "exit code 2");
    assert!(ChildExit::ExitUnknown.to_string().contains("no exit"));
}

/// Python `TestBoot::test_child_program_receives_socket_and_parent_pid`,
/// and the forwarding half of `TestInterpreterFlags`: the child gets the
/// arguments of its command as given, then its socket descriptor and the
/// worker pid. (Here `sh -c` reads the first argument after the script as
/// `$0`.)
#[tokio::test]
async fn the_child_gets_its_command_arguments_then_its_socket_and_the_worker_pid() {
    let path = test_file("argv");
    let script = format!(r#"printf '%s %s %s' "$0" "$#" "$2" > "{}""#, path.display());
    let command = ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into(), "-O".into()],
    };
    let spawner = Spawner::start().unwrap();

    let mut child = spawner.handle().spawn(command).await.unwrap();

    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::ExitedWith(0))
    );
    let seen = std::fs::read_to_string(&path).unwrap();
    let _ = std::fs::remove_file(&path);
    assert_eq!(seen, format!("-O 2 {}", std::process::id()));
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
}

/// Python `TestChildSend::test_a_frame_with_a_small_body_is_one_write` and
/// `::test_a_large_body_goes_in_a_write_of_its_own`: a frame reaches the
/// child byte for byte, with its body joined to the header or written
/// apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_reaches_the_child_whole_with_a_small_or_a_large_body() {
    for body_bytes in [64, JOINED_WRITE_BODY_BYTES + 10] {
        let frame = ParentFrame::Run {
            run: RunFrame {
                task_id: Uuid::from_u128(1),
                task_name: "app.tasks.send".to_owned(),
                queue_name: perennial_core_model::events::QueueName::cut("default"),
                attempt: perennial_core_model::events::AttemptNumber::SMALLEST,
                max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
                worker_id: 1,
                claim_generation: 7,
                begun_at: Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0).unwrap(),
                retention_class_id: 1,
                tree_root: uuid::Uuid::from_u128(0x7007),
                operation_chain_root: uuid::Uuid::from_u128(0x7007),
                lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
                origin: 1,
                workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
                work: IsolatedWork::Run {
                    cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                        perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                    )
                    .expect("default grace"),
                },
                input: TaskInputText::new(format!("\"{}\"", "a".repeat(body_bytes))),
                trace: perennial_core_model::events::RunTrace::NoCarrier,
            },
            run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
        };
        let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
        let path = test_file("frame");
        // `dd` with one-byte blocks takes exactly the frame; BSD `head -c`
        // (macOS) reads a full stdio buffer and drops what it does not write.
        let script = format!(
            r#"dd bs=1 count={} <&"$0" 2>/dev/null > "{}""#,
            bytes.len(),
            path.display()
        );
        let spawner = Spawner::start().unwrap();
        let spawned = spawner.handle().spawn(shell(&script)).await.unwrap();
        let mut channel = ChildChannel::attach(
            spawned,
            spawner.handle(),
            MailboxBound::for_seats(NonZeroUsize::MIN),
            CHILD_KILL_WAIT,
        )
        .unwrap();

        channel.send(&frame).await.unwrap();

        assert_eq!(
            channel.wait_exit(TEST_WAIT).await,
            ChildExit::Reaped(ReapedExit::ExitedWith(0))
        );
        let received = std::fs::read(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        assert!(
            received == bytes,
            "a body of {body_bytes} bytes arrived changed"
        );
        let _ = channel.dispose().await;
        assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
    }
}

/// Python `TestVerdicts::test_half_a_frame_still_unread_is_reported_partial`:
/// a child that dies after half a frame is lost, and the loss says that a
/// partial frame was discarded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn half_a_frame_before_the_death_is_reported_partial() {
    let ready = ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(1).unwrap(),
        rss: RssReading::Unreadable,
    });
    let bytes = encode_child_frame(&ready).unwrap().to_bytes();
    let half: String = bytes[..bytes.len() - 1]
        .iter()
        .map(|byte| format!("\\{byte:03o}"))
        .collect();
    let script = format!(r#"printf '{half}' >&"$0"; exit 9"#);
    let spawner = Spawner::start().unwrap();
    let spawned = spawner.handle().spawn(shell(&script)).await.unwrap();
    let mut channel = ChildChannel::attach(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
    )
    .unwrap();

    let wait = channel.await_frame(Some(TEST_WAIT)).await;

    assert_eq!(
        wait,
        FrameWait::Lost(ChildLost {
            cause: LossCause::ChildDied,
            exit: ChildExit::Reaped(ReapedExit::ExitedWith(9)),
            partial: PartialFrame::Discarded,
            pid: channel.pid(),
        })
    );
    let _ = channel.dispose().await;
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
}

/// A sink that keeps each batch that it was offered.
#[derive(Default)]
struct KeepingSink {
    batches: std::sync::Mutex<Vec<crate::worker::executor::protocol::NoticeBatch>>,
}

impl notice_route::NoticeSink for KeepingSink {
    fn offer(&self, batch: crate::worker::executor::protocol::NoticeBatch) {
        self.batches.lock().unwrap().push(batch);
    }
}

/// A bell that counts its rings.
#[derive(Default)]
struct CountingBell {
    rings: std::sync::atomic::AtomicUsize,
}

impl notice_route::FeedBell for CountingBell {
    fn ring(&self) {
        let _before = self.rings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn printf_of(frames: &[ChildFrame]) -> String {
    frames
        .iter()
        .flat_map(|frame| encode_child_frame(frame).unwrap().to_bytes())
        .map(|byte| format!("\\{byte:03o}"))
        .collect()
}

fn notice_frame() -> ChildFrame {
    ChildFrame::NoticeEvents(
        crate::worker::executor::protocol::NoticeBatch::new(1, vec![7, 8, 9]).unwrap(),
    )
}

fn ready_frame() -> ChildFrame {
    ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(1).unwrap(),
        rss: RssReading::Unreadable,
    })
}

/// A `notice_events` frame goes to the route of its channel and takes no
/// place in the inbox: the frames about runs come in their order, and the
/// notices come to the sink in theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notice_events_frame_goes_to_the_route_and_never_to_the_inbox() {
    let script = format!(
        r#"printf '{}' >&"$0"; exit 0"#,
        printf_of(&[
            notice_frame(),
            ChildFrame::FeedWritten,
            ready_frame(),
            notice_frame()
        ])
    );
    let sink = std::sync::Arc::new(KeepingSink::default());
    let bell = std::sync::Arc::new(CountingBell::default());
    let spawner = Spawner::start().unwrap();
    let spawned = spawner.handle().spawn(shell(&script)).await.unwrap();
    let mut channel = ChildChannel::attach_routing(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
        (
            notice_route::NoticeRoute::SinkAndBell(
                std::sync::Arc::clone(&sink) as std::sync::Arc<dyn notice_route::NoticeSink>,
                std::sync::Arc::clone(&bell) as std::sync::Arc<dyn notice_route::FeedBell>,
            ),
            super::AttemptRoute::NotServed,
        ),
    )
    .unwrap();

    let first = channel.await_frame(Some(TEST_WAIT)).await;

    assert_eq!(first, FrameWait::Frame(ready_frame()));
    let _exit = channel.wait_exit(TEST_WAIT).await;
    let second = channel.await_frame(Some(TEST_WAIT)).await;
    assert!(matches!(second, FrameWait::Lost(_)), "{second:?}");
    let kept = sink.batches.lock().unwrap().clone();
    assert_eq!(kept.len(), 2);
    assert_eq!(kept[0].packed(), &[7, 8, 9]);
    let rings = bell.rings.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(rings, 1, "the feed_written frame rings the bell once");
    let _ = channel.dispose().await;
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
}

/// With no route, a notice frame is dropped: the child is not killed, and
/// the frames about runs come as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notice_events_frame_with_no_route_is_dropped_and_the_child_lives() {
    let script = format!(
        r#"printf '{}' >&"$0"; exit 0"#,
        printf_of(&[notice_frame(), ready_frame()])
    );
    let spawner = Spawner::start().unwrap();
    let spawned = spawner.handle().spawn(shell(&script)).await.unwrap();
    let mut channel = ChildChannel::attach(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
    )
    .unwrap();

    let first = channel.await_frame(Some(TEST_WAIT)).await;

    assert_eq!(first, FrameWait::Frame(ready_frame()));
    let _ = channel.dispose().await;
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
}

/// A kill request to a spawner whose thread ended gets its answer
/// ([`KillOutcome::SpawnerStopped`]): the request does not wait in the queue
/// of a thread that no longer reads it. A slot sends such a request after it
/// read that the spawner stopped.
#[tokio::test]
async fn a_kill_request_to_a_spawner_whose_thread_ended_is_answered() {
    let command = ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), "exit 0".into()],
    };
    let spawner = Spawner::start().unwrap();
    let handle = spawner.handle();
    let mut child = handle.spawn(command).await.unwrap();
    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::ExitedWith(0))
    );
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);

    let answered =
        tokio::time::timeout(Duration::from_secs(2), handle.kill_session(child.id)).await;

    assert_eq!(
        answered.ok(),
        Some(KillOutcome::SpawnerStopped),
        "the kill request got no answer within 2 s after the spawner thread ended"
    );
}
