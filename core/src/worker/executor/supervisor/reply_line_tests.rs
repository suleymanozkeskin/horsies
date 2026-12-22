//! The reply of a relayed call on the socket of its child: a reply waits for
//! the socket as long as the writers before it hold it, and a child that does
//! not take a reply in time is killed. The children are real processes; the
//! line of each is a socket pair of the test.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::UnixStream;

use super::channel::WriterLine;
use super::relay::ReplyNotSent;
use super::*;
use crate::operations::wire::WireReply;
use crate::worker::executor::protocol::{
    decode_parent_frame, parse_header, AttemptCallId, AttemptReply, AttemptReplyFrame, ParentFrame,
    HEADER_BYTES,
};

const TEST_WAIT: Duration = Duration::from_secs(10);
/// The write bound of the lines of these tests, in place of the one of a
/// worker, and how long a test holds a socket: past that bound.
const WRITE_BOUND: Duration = Duration::from_millis(500);
const SOCKET_HOLD: Duration = Duration::from_secs(1);
/// The writes that fill the socket of a child that reads nothing: far more
/// bytes than a socket buffer holds.
const MAX_FILL_WRITES: usize = 16_384;
const FILL_CHUNK_BYTES: usize = 4_096;

/// A child that sleeps and reads nothing.
async fn sleeping_child(spawner: &Spawner) -> SpawnedChild {
    spawner
        .handle()
        .spawn(ChildCommand {
            program: crate::test_support::SCRIPT_SHELL.into(),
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

/// The reply that comes next on `stream`.
async fn next_reply(stream: &mut UnixStream) -> AttemptReply {
    let frame = tokio::time::timeout(TEST_WAIT, async {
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
    .expect("the frame arrives in time");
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
