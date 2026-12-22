//! The renewal of the seat lease of a held child: the frame carries the time
//! that the lease has left at its write, and a child that does not take the
//! frame in time is killed. The children are real processes; the line of
//! each is a socket pair of the test.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::io::AsyncReadExt;
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::UnixStream;

use super::super::scripted::{shell, SPAWNER_STOP_WAIT, STATE_WAIT};
use super::*;
use crate::worker::executor::protocol::{decode_parent_frame, ParentFrame, RunLease, HEADER_BYTES};
use crate::worker::executor::supervisor::{
    test_shared_writer, wait_for_exit, ChildExit, ReapedExit, SpawnedChild, Spawner,
};

/// The lease of the renewals of these tests at their start.
const LEASE: Duration = Duration::from_secs(25);
/// How long a test holds the socket of a child before its renewal writes.
const LINE_HOLD: Duration = Duration::from_millis(500);
/// The write bound of the renewal that must stall, in place of the one of a
/// worker.
const SHORT_WRITE_BOUND: Duration = Duration::from_millis(200);
/// The writes that fill the socket of a child that reads nothing: far more
/// bytes than a socket buffer holds.
const MAX_FILL_WRITES: usize = 16_384;
const FILL_CHUNK_BYTES: usize = 4_096;

/// A child that sleeps, held on the line of the write half `writer`.
async fn held_child(
    spawner: &Spawner,
    writer: &Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
) -> (SpawnedChild, SlotHeldChild) {
    let spawned = spawner
        .handle()
        .spawn(shell("exec sleep 60"))
        .await
        .expect("the child starts");
    let held = SlotHeldChild {
        id: spawned.id,
        pid: spawned.pid,
        spawner: spawner.handle(),
        kill_mark: WorkerKillMark::default(),
        run_lease_line: RunLeaseLine::on(writer),
        runtime: tokio::runtime::Handle::current(),
    };
    (spawned, held)
}

/// Fills the socket of `writer` until it takes no more bytes: the child on
/// the other end reads nothing.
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

/// The lease of the `run_lease` frame that comes next on `stream`.
async fn next_lease(stream: &mut UnixStream) -> RunLease {
    let frame = tokio::time::timeout(STATE_WAIT, async {
        let mut header = [0_u8; HEADER_BYTES];
        let _read = stream.read_exact(&mut header).await.expect("the header");
        let meta_bytes = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        let mut meta = vec![0_u8; usize::try_from(meta_bytes).expect("a small frame")];
        let _read = stream.read_exact(&mut meta).await.expect("the metadata");
        decode_parent_frame(&meta, Vec::new()).expect("the frame decodes")
    })
    .await
    .expect("the frame arrives in time");
    let ParentFrame::RunLease(lease) = frame else {
        panic!("a renewal sends a run_lease frame: {frame:?}");
    };
    lease
}

/// A renewal that waited for the socket of its child gives the time that the
/// lease has left at the write of the frame, never the lease of the beat: a
/// longer lease lets the child run on after the worker stopped itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_that_waited_for_the_socket_gives_the_time_that_is_left() {
    let spawner = Spawner::start().unwrap();
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let writer = test_shared_writer(ours);
    let (_spawned, child) = held_child(&spawner, &writer).await;
    let slot_hold = writer.lock().await;

    child.update_seat_lease(SeatLease::given_now(Some(LEASE)));
    tokio::time::sleep(LINE_HOLD).await;
    drop(slot_hold);
    let lease = next_lease(&mut theirs).await;

    let left = lease.remaining().expect("an enforced lease");
    assert!(
        left <= LEASE.saturating_sub(LINE_HOLD),
        "the renewal gives the lease of the beat: {left:?} left of {LEASE:?} after {LINE_HOLD:?}"
    );
    let _report = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A child that does not take its lease frame within the write bound is
/// killed, because a part of the frame can be on its socket. A child that
/// takes it runs on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_does_not_take_its_lease_frame_in_time_is_killed() {
    let spawner = Spawner::start().unwrap();
    let (stalled_ours, _stalled_theirs) = UnixStream::pair().unwrap();
    let (healthy_ours, _healthy_theirs) = UnixStream::pair().unwrap();
    let stalled_writer = test_shared_writer(stalled_ours);
    let healthy_writer = test_shared_writer(healthy_ours);
    let (mut stalled, stalled_child) = held_child(&spawner, &stalled_writer).await;
    let (healthy, healthy_child) = held_child(&spawner, &healthy_writer).await;
    fill_socket(&stalled_writer).await;
    let lease = SeatLease::given_now(Some(LEASE));

    healthy_child
        .renew_seat_lease(lease, SHORT_WRITE_BOUND)
        .await;
    stalled_child
        .renew_seat_lease(lease, SHORT_WRITE_BOUND)
        .await;

    assert_eq!(
        wait_for_exit(&mut stalled.exit, STATE_WAIT).await,
        ChildExit::Reaped(ReapedExit::KilledBySignal(9)),
        "the child that takes no lease frame is killed"
    );
    assert_eq!(
        stalled_child.kill_mark.read(),
        WorkerKillMark::default().read(),
        "the loss is a death of the child, not a kill at the stop of the worker"
    );
    assert_eq!(*healthy.exit.borrow(), ExitState::Running);
    let _report = spawner.stop(SPAWNER_STOP_WAIT);
}
