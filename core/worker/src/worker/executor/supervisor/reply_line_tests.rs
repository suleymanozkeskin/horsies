//! The frames that wait for the socket of a child. The reply of a relayed call
//! waits as long as the writers before it hold the socket, and a child that does
//! not take it in time is killed. A run frame carries the lease that is left at
//! its write. The children are real processes; the socket of each is a socket
//! pair of the test.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::UnixStream;

use super::channel::WriterLine;
use super::relay::ReplyNotSent;
use super::*;
use crate::worker::executor::protocol::{
    decode_parent_frame, parse_header, AttemptCallId, AttemptReply, AttemptReplyFrame,
    CancelGraceMicros, IsolatedWork, ParentFrame, RunFrame, RunLease, RunLeaseMicros, RunWorkflow,
    TaskInputText, HEADER_BYTES,
};
use perennial_core_model::core::task::retry::MIN_CANCEL_GRACE_MICROS;
use perennial_core_model::events::{AttemptNumber, MaxRetries, QueueName, RunTrace};
use perennial_core_operations::operations::wire::WireReply;

const TEST_WAIT: Duration = Duration::from_secs(10);
/// The write bound of the lines of these tests, in place of the one of a
/// worker, and how long a test holds a socket: past that bound.
const WRITE_BOUND: Duration = Duration::from_millis(500);
const SOCKET_HOLD: Duration = Duration::from_secs(1);
/// The writes that fill the socket of a child that reads nothing: far more
/// bytes than a socket buffer holds.
const MAX_FILL_WRITES: usize = 16_384;
const FILL_CHUNK_BYTES: usize = 4_096;
/// The lease of the worker when a test sends a run frame, and how long the frame
/// waits for the socket: less than the bound of its send.
const LEASE_MICROS: u64 = 20_000_000;
const LEASE_WAIT: Duration = Duration::from_secs(8);

/// A child that sleeps and reads nothing.
async fn sleeping_child(spawner: &Spawner) -> SpawnedChild {
    spawner
        .handle()
        .spawn(ChildCommand {
            program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
            args: vec!["-c".into(), "exec sleep 60".into()],
        })
        .await
        .expect("the child starts")
}

/// Fills the socket of `writer` until it takes no more bytes.
async fn fill_socket(writer: &tokio::sync::Mutex<OwnedWriteHalf>) {
    let held = writer.lock().await;
    // The first write needs the runtime to have seen that the socket takes
    // bytes: without it, a write that could go out answers `WouldBlock`.
    held.writable().await.expect("the socket takes bytes");
    let chunk = [0_u8; FILL_CHUNK_BYTES];
    for _ in 0..MAX_FILL_WRITES {
        match held.try_write(&chunk) {
            Ok(_written) => {}
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return,
            Err(error) => panic!("the fill write failed: {error}"),
        }
    }
    panic!("the socket took {MAX_FILL_WRITES} writes of {FILL_CHUNK_BYTES} bytes");
}

/// The answer of the call that these tests reply to.
fn answer() -> AttemptReply {
    AttemptReply::Reply(WireReply::Answered {
        meta: br#"{"answer":{}}"#.to_vec(),
        values: b"value bytes".to_vec(),
    })
}

fn reply_frame() -> AttemptReplyFrame {
    let call_id = AttemptCallId::new(4).expect("a call number");
    AttemptReplyFrame::new(call_id, &answer())
}

/// The frame that comes next on `stream`.
async fn next_frame(stream: &mut UnixStream) -> ParentFrame {
    tokio::time::timeout(TEST_WAIT, async {
        let mut header = [0_u8; HEADER_BYTES];
        let _read = stream.read_exact(&mut header).await.expect("the header");
        let sizes = parse_header(header).expect("a header within its bounds");
        let mut meta = vec![0_u8; sizes.meta_bytes()];
        let _read = stream.read_exact(&mut meta).await.expect("the metadata");
        let mut body = vec![0_u8; sizes.body_bytes()];
        let _read = stream.read_exact(&mut body).await.expect("the body");
        decode_parent_frame(&meta, body).expect("the frame decodes")
    })
    .await
    .expect("the frame arrives in time")
}

/// The reply that comes next on `stream`.
async fn next_reply(stream: &mut UnixStream) -> AttemptReply {
    let frame = next_frame(stream).await;
    let ParentFrame::AttemptReply(reply) = frame else {
        panic!("the line writes replies: {frame:?}");
    };
    reply.into_reply()
}

/// A part of the reply can be on the socket of a child that stopped to read:
/// the next frame of the parent would be read as the rest of it. So the child is
/// killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_does_not_take_a_reply_in_time_is_killed() {
    let spawner = Spawner::start().expect("the spawner starts");
    let (ours, _theirs) = UnixStream::pair().expect("a socket pair");
    let writer = test_shared_writer(ours);
    let mut child = sleeping_child(&spawner).await;
    let line = WriterLine::new(&writer, child.id, child.pid, spawner.handle());
    fill_socket(&writer).await;

    let written = line.write_reply(reply_frame(), WRITE_BOUND).await;

    assert_eq!(written, Err(ReplyNotSent::Stalled));
    assert_eq!(
        wait_for_exit(&mut child.exit, TEST_WAIT).await,
        ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
        "the child that takes no reply is killed"
    );
    let _report = spawner.stop(TEST_WAIT);
}

/// The frame of an isolated run, sent with the lease [`LEASE_MICROS`].
fn run_frame() -> ParentFrame {
    let task_id = uuid::Uuid::from_u128(7);
    ParentFrame::Run {
        run: RunFrame {
            task_id,
            task_name: "app.tasks.waits".to_owned(),
            queue_name: QueueName::cut("default"),
            attempt: AttemptNumber::SMALLEST,
            max_retries: MaxRetries::SMALLEST,
            worker_id: 1,
            claim_generation: 1,
            begun_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            retention_class_id: 1,
            tree_root: task_id,
            operation_chain_root: task_id,
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: 1,
            workflow: RunWorkflow::NotInWorkflow,
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(MIN_CANCEL_GRACE_MICROS)
                    .expect("a cancel grace"),
            },
            trace: RunTrace::NoCarrier,
            input: TaskInputText::new("{}".to_owned()),
        },
        run_lease: RunLease::Until {
            remaining_micros: RunLeaseMicros::new(LEASE_MICROS).expect("a lease"),
        },
    }
}

/// The child counts the lease of a run frame from the time at which it reads the
/// frame. So the frame carries what is left of the lease once it has the socket:
/// a lease of the time before would let a run go on after its worker stopped.
#[tokio::test]
async fn a_run_frame_that_waited_for_the_socket_carries_the_lease_that_is_left() {
    let spawner = Spawner::start().expect("the spawner starts");
    let (ours, theirs) = std::os::unix::net::UnixStream::pair().expect("a socket pair");
    let mut child = sleeping_child(&spawner).await;
    child.socket = ours;
    let mut channel = ChildChannel::attach(
        child,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
    )
    .expect("the socket joins the runtime");
    theirs.set_nonblocking(true).expect("a socket of the test");
    let mut theirs = UnixStream::from_std(theirs).expect("a socket of the test");
    let writer_before = channel.writer_for_test().lock_owned().await;
    tokio::time::pause();

    let frame = run_frame();
    let mut sent = Box::pin(channel.send(&frame));
    assert!(futures::poll!(sent.as_mut()).is_pending(), "it waits");
    tokio::time::advance(LEASE_WAIT).await;
    drop(writer_before);
    assert_eq!(sent.await, Ok(()));
    tokio::time::resume();

    let ParentFrame::Run { run_lease, .. } = next_frame(&mut theirs).await else {
        panic!("the channel wrote the run frame");
    };
    let left = run_lease.remaining().expect("the lease is enforced");
    assert!(
        left <= Duration::from_micros(LEASE_MICROS) - LEASE_WAIT,
        "the lease does not count the wait for the socket: {left:?}"
    );
    let _exit = channel.dispose_lost().await;
    let _report = spawner.stop(TEST_WAIT);
}

/// The writers before a reply can hold the socket past the bound of one write.
/// The reply waits on: a reply that is not written leaves its call in the child
/// without an end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_that_waits_for_the_socket_past_the_write_bound_is_written() {
    let spawner = Spawner::start().expect("the spawner starts");
    let (ours, mut theirs) = UnixStream::pair().expect("a socket pair");
    let writer = test_shared_writer(ours);
    let child = sleeping_child(&spawner).await;
    let line = WriterLine::new(&writer, child.id, child.pid, spawner.handle());
    let writer_before = Arc::clone(&writer).lock_owned().await;

    let written = tokio::spawn(async move { line.write_reply(reply_frame(), WRITE_BOUND).await });
    tokio::time::sleep(SOCKET_HOLD).await;
    assert!(!written.is_finished(), "the reply waits for the socket");
    drop(writer_before);

    let written = tokio::time::timeout(TEST_WAIT, written)
        .await
        .expect("the reply is written once the socket is free")
        .expect("the line does not panic");
    assert_eq!(written, Ok(()));
    assert_eq!(next_reply(&mut theirs).await, answer());
    assert_eq!(
        *child.exit.borrow(),
        ExitState::Running,
        "a wait for the socket is no fault of the child"
    );
    let _killed = spawner.handle().kill_session(child.id).await;
    let _report = spawner.stop(TEST_WAIT);
}
