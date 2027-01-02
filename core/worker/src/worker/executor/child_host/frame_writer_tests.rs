//! The frame writer of a child: the two lanes, the progress slot, the order
//! rule and the bound. The tests of the order start no writer thread:
//! [`FrameWriter::without_thread`] keeps the frames in the lanes, and the test
//! takes them in the order that the writer thread writes them. The end of the
//! process at a panic of the writer thread is shown in a probe process.

use std::io::Read;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use uuid::Uuid;

use super::frame_writer::ProgressSet;
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    encode_child_frame, note_a_body_began, ChildFrame, DeadlineMovedFrame, EndProgressFrame,
    LoopBlockedFrame, LoopCulprit, NoLeftWork, ReportedResult, ResultFrame, RunEnd, RunRef,
    SeatEnd, SharedResultFrame, TimeLeftMicros, CORE_STOPPED_EXIT_CODE,
    DEFECT_BEFORE_ANY_BODY_EXIT_CODE,
};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::reported_work::{BlockedWhere, DispatchNumber, RssReading};
use perennial_core_model::events::AttemptStart;
use perennial_core_model::process_exit::{ExitDrain, ProcessExit};

/// The bound of the lanes in the tests of the bound.
const SMALL_BOUND: usize = 2;
/// The seats of the test of the held writer, and the bound that
/// `MailboxBound::for_seats` gives for them.
const SEATS: u64 = 16;
const SEATS_BOUND: usize = 4 * (SEATS as usize) + 2;
/// How often each seat sets its entry while the writer is held: more than
/// the bound of the lanes allows frames.
const SETS_PER_SEAT: u64 = 200;
/// The longest a test waits for a send that must finish.
const SEND_WAIT: Duration = Duration::from_secs(20);
/// The variable that makes a process of the test binary the probe
/// ([`frame_writer_probe`]).
const PROBE_ENV: &str = "PERENNIAL_TEST_FRAME_WRITER_PROBE";
/// The values of [`PROBE_ENV`]: whether a body of a run began in the process.
const PROBE_AFTER_A_BODY: &str = "after-a-body";
const PROBE_BEFORE_ANY_BODY: &str = "before-any-body";
const PROBE_TEST: &str = "worker::executor::child_host::frame_writer_tests::frame_writer_probe";
/// The longest life of the probe, and its exit code when its writer thread did
/// not end it.
const PROBE_WAIT: Duration = Duration::from_secs(20);
const PROBE_LIVED_EXIT_CODE: i32 = 3;

fn run(number: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(number).expect("a dispatch number"),
        task_id: Uuid::from_u128(u128::from(number)),
    }
}

fn work(count: u64) -> EndWork {
    EndWork::new(count).expect("a count within the bound")
}

fn progress(number: u64, count: u64) -> EndProgressFrame {
    EndProgressFrame {
        run: run(number),
        work: work(count),
    }
}

fn progress_frame(number: u64, count: u64) -> ChildFrame {
    ChildFrame::EndProgress(progress(number, count))
}

fn result_of(number: u64) -> ChildFrame {
    ChildFrame::SharedResult(SharedResultFrame {
        run: run(number),
        end: SeatEnd::TimedOut,
        started_at: AttemptStart::NotReported,
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    })
}

/// A frame of the whole child: it belongs to no run.
fn child_wide_frame() -> ChildFrame {
    ChildFrame::LoopBlocked(LoopBlockedFrame {
        culprit: LoopCulprit::Unknown,
        blocked_micros: 5000000,
        location: BlockedWhere::cut("the event loop of the host program"),
    })
}

/// A progress entry of a run replaces the entry that the run set before.
#[tokio::test]
async fn a_progress_entry_replaces_the_entry_of_its_run() {
    let (writer, mut queued) = FrameWriter::without_thread(SMALL_BOUND);
    assert_eq!(writer.set_progress(progress(1, 1)), ProgressSet::Set);
    assert_eq!(writer.set_progress(progress(1, 5)), ProgressSet::Set);
    assert_eq!(queued.count(), 1);
    assert_eq!(queued.take().await, progress_frame(1, 5));
}

fn moved(number: u64, left_micros: u64) -> ChildFrame {
    ChildFrame::DeadlineMoved(DeadlineMovedFrame {
        run: run(number),
        left: TimeLeftMicros::new(left_micros).expect("in bounds"),
    })
}

/// A body that waits for its begin sends `deadline_moved` again and again: the run
/// holds one entry, which waits for no room, also when the lanes are full.
#[tokio::test]
async fn a_moved_deadline_replaces_the_one_of_its_run_and_never_waits() {
    let (writer, mut queued) = FrameWriter::without_thread(SMALL_BOUND);
    for _frame in 0..SMALL_BOUND {
        writer.send(child_wide_frame()).await;
    }
    for left in 1..=50 {
        tokio::time::timeout(Duration::from_secs(5), writer.send(moved(1, left)))
            .await
            .expect("the entry waits for no room");
    }
    assert_eq!(queued.count(), SMALL_BOUND + 1);
    assert_eq!(queued.take().await, moved(1, 50));
}

/// A later frame of the run removes the entry: the parent refuses a
/// `deadline_moved` after the report of a stop. The progress of the end path takes
/// its place.
#[tokio::test]
async fn a_moved_deadline_never_follows_a_later_frame_of_its_run() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(moved(1, 7)).await;
    writer.send(ChildFrame::CancelFired(run(1))).await;
    writer.send(moved(2, 7)).await;
    assert_eq!(writer.set_progress(progress(2, 1)), ProgressSet::Set);
    assert_eq!(queued.count(), 2);
    assert_eq!(queued.take().await, progress_frame(2, 1));
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(1)));
}

/// A frame of a run that goes to the control lane removes the progress entry
/// of that run; the entry of another run stays.
#[tokio::test]
async fn a_control_frame_of_a_run_removes_its_progress_entry_and_no_other() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    assert_eq!(writer.set_progress(progress(1, 3)), ProgressSet::Set);
    assert_eq!(writer.set_progress(progress(2, 4)), ProgressSet::Set);
    writer.send(ChildFrame::CancelFired(run(1))).await;
    assert_eq!(queued.count(), 2);
    assert_eq!(queued.take().await, progress_frame(2, 4));
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(1)));
}

/// A frame of a run that goes to the body lane removes the progress entry of
/// that run: an entry never follows the result of its run.
#[tokio::test]
async fn a_result_of_a_run_removes_its_progress_entry() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    assert_eq!(writer.set_progress(progress(1, 3)), ProgressSet::Set);
    writer.send(result_of(1)).await;
    assert_eq!(queued.count(), 1);
    assert_eq!(queued.take().await, result_of(1));
}

/// The slot holds one entry for each of `bound` runs. An entry of another
/// run is refused when the slot is full; an entry of a run that has one
/// replaces it.
#[tokio::test]
async fn the_progress_slot_refuses_a_new_run_when_it_holds_bound_runs() {
    let (writer, queued) = FrameWriter::without_thread(SMALL_BOUND);
    assert_eq!(writer.set_progress(progress(1, 1)), ProgressSet::Set);
    assert_eq!(writer.set_progress(progress(2, 1)), ProgressSet::Set);
    assert_eq!(writer.set_progress(progress(3, 1)), ProgressSet::SlotsFull);
    assert_eq!(writer.set_progress(progress(1, 2)), ProgressSet::Set);
    assert_eq!(queued.count(), 2);
}

/// Progress entries are outside the bound of the lanes: with the lanes full,
/// a progress entry is set at once, and a frame waits.
#[tokio::test]
async fn a_progress_entry_is_set_with_the_lanes_full_and_a_frame_waits() {
    let (writer, mut queued) = FrameWriter::without_thread(SMALL_BOUND);
    writer.send(ChildFrame::CancelFired(run(1))).await;
    writer.send(ChildFrame::CancelFired(run(2))).await;
    assert_eq!(queued.lane_count(), SMALL_BOUND);
    assert_eq!(writer.set_progress(progress(3, 1)), ProgressSet::Set);
    let waits = tokio::time::timeout(Duration::ZERO, writer.send(ChildFrame::CancelFired(run(4))));
    assert!(
        waits.await.is_err(),
        "the send waits while the lanes are full"
    );
    assert_eq!(queued.take().await, progress_frame(3, 1));
}

/// A sender in async code that waited for room queues its frame once a
/// frame is taken.
#[tokio::test]
async fn a_waiting_send_is_queued_when_a_frame_is_taken() {
    let (writer, mut queued) = FrameWriter::without_thread(1);
    writer.send(ChildFrame::CancelFired(run(1))).await;
    let waiting = {
        let writer = writer.clone();
        tokio::spawn(async move { writer.send(ChildFrame::CancelFired(run(2))).await })
    };
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(1)));
    tokio::time::timeout(SEND_WAIT, waiting)
        .await
        .expect("the send is queued within the wait")
        .expect("the sending task ends");
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(2)));
}

/// A sender on a thread that is not a runtime thread waits for room too.
#[tokio::test]
async fn a_waiting_send_on_a_thread_is_queued_when_a_frame_is_taken() {
    let (writer, mut queued) = FrameWriter::without_thread(1);
    writer.send(ChildFrame::CancelFired(run(1))).await;
    let sender = {
        let writer = writer.clone();
        std::thread::spawn(move || writer.send_blocking(ChildFrame::CancelFired(run(2))))
    };
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(1)));
    let joined = tokio::task::spawn_blocking(move || sender.join())
        .await
        .expect("the join task ends");
    joined.expect("the sending thread ends");
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(2)));
}

/// A control frame of a run whose result is queued stays after that result,
/// and a control frame of a run with no frame in the body lane goes before
/// the frames of the body lane.
#[tokio::test]
async fn a_control_frame_stays_behind_the_queued_result_of_its_run() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(result_of(1)).await;
    writer.send(ChildFrame::CancelFired(run(1))).await;
    writer.send(ChildFrame::CancelFired(run(2))).await;
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(2)));
    assert_eq!(queued.take().await, result_of(1));
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(1)));
}

/// A control frame of a run with a frame in write goes to the body lane, so
/// it follows the frames queued in the body lane before it.
#[tokio::test]
async fn a_control_frame_of_a_run_with_a_frame_in_write_follows_the_body_lane() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(result_of(1)).await;
    let (written, held) = queued.take_held().await;
    assert_eq!(written, result_of(1));
    writer.send(child_wide_frame()).await;
    writer.send(ChildFrame::CancelFired(run(1))).await;
    drop(held);
    assert_eq!(queued.take().await, child_wide_frame());
    assert_eq!(queued.take().await, ChildFrame::CancelFired(run(1)));
}

/// The writer is held in a large frame of seat 1. Seats 9 to 16 set progress
/// entries, more often than the bound of the lanes allows frames, and seats
/// 2 to 8 queue control frames: every send returns at once and nothing is
/// lost. When the frame ends, the progress entries and the control frames are
/// written before the next frame of the body lane. (A frame of a run removes
/// the progress entry of that run, so the two groups of seats are apart.)
#[tokio::test]
async fn progress_and_control_frames_are_written_before_the_next_body_frame() {
    const CONTROL_SEATS: u64 = 8;
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(result_of(1)).await;
    let (_large, held) = queued.take_held().await;
    writer.send(result_of(17)).await;
    for count in 1..=SETS_PER_SEAT {
        for seat in (CONTROL_SEATS + 1)..=SEATS {
            assert_eq!(writer.set_progress(progress(seat, count)), ProgressSet::Set);
        }
    }
    for seat in 2..=CONTROL_SEATS {
        writer.send(ChildFrame::SecondCancel(run(seat))).await;
    }
    drop(held);
    // The slot first, one entry for each progress seat with its last count,
    // in the order of the dispatch number ...
    for seat in (CONTROL_SEATS + 1)..=SEATS {
        assert_eq!(
            queued.take().await,
            ChildFrame::EndProgress(progress(seat, SETS_PER_SEAT))
        );
    }
    // ... then the control frames of the other seats, then the body lane.
    for seat in 2..=CONTROL_SEATS {
        assert_eq!(queued.take().await, ChildFrame::SecondCancel(run(seat)));
    }
    assert_eq!(queued.take().await, result_of(17));
    assert_eq!(queued.count(), 0);
}

/// Seats 2 to 9 stop runs: each queues three control frames. Child-wide frames
/// fill the lanes to the bound while the writer is held in a large frame of
/// seat 1. Seats 10 to 16 then set progress entries, more often than the
/// bound of the lanes allows frames: every set returns at once, although the
/// lanes are full, and a frame of the lanes waits. When the frame ends, the
/// entries come first, then the control frames, then the body lane, and no
/// frame is lost.
#[tokio::test]
async fn a_progress_entry_is_set_at_once_while_the_writer_is_held_and_the_lanes_are_full() {
    const STOPPING_SEATS: u64 = 9;
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(result_of(1)).await;
    let (_large, held) = queued.take_held().await;
    for seat in 2..=STOPPING_SEATS {
        writer.send(ChildFrame::DeadlineFired(run(seat))).await;
        writer.send(ChildFrame::CancelFired(run(seat))).await;
        writer.send(ChildFrame::SecondCancel(run(seat))).await;
    }
    let control_frames = 3 * usize::try_from(STOPPING_SEATS - 1).expect("a small count");
    for _ in control_frames..SEATS_BOUND {
        writer.send(child_wide_frame()).await;
    }
    assert_eq!(queued.lane_count(), SEATS_BOUND);
    for count in 1..=SETS_PER_SEAT {
        for seat in (STOPPING_SEATS + 1)..=SEATS {
            assert_eq!(writer.set_progress(progress(seat, count)), ProgressSet::Set);
        }
    }
    let waits = tokio::time::timeout(Duration::ZERO, writer.send(ChildFrame::CancelFired(run(2))));
    assert!(
        waits.await.is_err(),
        "a frame waits while the lanes are full"
    );
    drop(held);
    for seat in (STOPPING_SEATS + 1)..=SEATS {
        assert_eq!(
            queued.take().await,
            ChildFrame::EndProgress(progress(seat, SETS_PER_SEAT))
        );
    }
    for seat in 2..=STOPPING_SEATS {
        assert_eq!(queued.take().await, ChildFrame::DeadlineFired(run(seat)));
        assert_eq!(queued.take().await, ChildFrame::CancelFired(run(seat)));
        assert_eq!(queued.take().await, ChildFrame::SecondCancel(run(seat)));
    }
    for _ in control_frames..SEATS_BOUND {
        assert_eq!(queued.take().await, child_wide_frame());
    }
    assert_eq!(queued.count(), 0);
}

/// The frames of a run keep their order across the lanes: a `cancel_fired`
/// that follows the `deadline_fired` of its run goes after it.
#[tokio::test]
async fn the_control_frames_of_a_run_keep_their_order() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(ChildFrame::DeadlineFired(run(1))).await;
    writer.send(ChildFrame::SecondCancel(run(1))).await;
    assert_eq!(queued.take().await, ChildFrame::DeadlineFired(run(1)));
    assert_eq!(queued.take().await, ChildFrame::SecondCancel(run(1)));
}

/// A frame of the whole child stays in the body lane in order with the
/// results: a `loop_blocked` frame queued after a result is written after it.
#[tokio::test]
async fn a_frame_of_the_whole_child_stays_after_the_results_queued_before_it() {
    let (writer, mut queued) = FrameWriter::without_thread(SEATS_BOUND);
    writer.send(result_of(1)).await;
    writer.send(child_wide_frame()).await;
    assert_eq!(queued.take().await, result_of(1));
    assert_eq!(queued.take().await, child_wide_frame());
}

/// An `end_progress` frame given to `send` takes the path of the slot: it
/// never waits, and it is not counted in the bound.
#[tokio::test]
async fn an_end_progress_frame_sent_through_send_takes_the_slot() {
    let (writer, queued) = FrameWriter::without_thread(1);
    writer.send(progress_frame(1, 2)).await;
    assert_eq!(queued.count(), 1);
    assert_eq!(queued.lane_count(), 0);
}

/// An `attempt_call` frame of the run `number`.
fn call_of(number: u64) -> ChildFrame {
    use crate::worker::executor::protocol::{AttemptCallFrame, AttemptCallId, AttemptOccupant};
    use perennial_core_operations::operations::wire::WireCall;
    ChildFrame::AttemptCall(
        AttemptCallFrame::new(
            AttemptCallId::new(number).expect("a call number"),
            AttemptOccupant::Shared {
                dispatch: DispatchNumber::new(number).expect("a dispatch number"),
                task_id: Uuid::from_u128(u128::from(number)),
            },
            &WireCall {
                meta: br#"{"op":"write_output","args":{}}"#.to_vec(),
                values: vec![7; 64],
            },
        )
        .expect("a call"),
    )
}

/// A control frame that the parent reads while a call frame is in write
/// waits for that one frame, and no more: it goes before every call frame
/// that waits.
#[tokio::test]
async fn a_control_frame_waits_behind_at_most_the_one_call_frame_that_is_in_write() {
    let (writer, mut queued) = FrameWriter::without_thread(8);
    for number in 1..=3 {
        writer.send(call_of(number)).await;
    }
    let (in_write, held) = queued.take_held().await;
    assert_eq!(in_write, call_of(1));

    writer.send(ChildFrame::DeadlineFired(run(9))).await;
    drop(held);

    assert_eq!(queued.take().await, ChildFrame::DeadlineFired(run(9)));
    assert_eq!(queued.take().await, call_of(2));
    assert_eq!(queued.take().await, call_of(3));
}

/// The body lane goes before the relay lane, and a progress entry goes
/// before both: a result that a run waits for is never behind a call.
#[tokio::test]
async fn a_result_and_a_progress_entry_go_before_the_call_frames_that_wait() {
    let (writer, mut queued) = FrameWriter::without_thread(8);
    writer.send(call_of(1)).await;
    writer.send(result_of(2)).await;
    assert_eq!(writer.set_progress(progress(3, 4)), ProgressSet::Set);

    assert_eq!(queued.take().await, progress_frame(3, 4));
    assert_eq!(queued.take().await, result_of(2));
    assert_eq!(queued.take().await, call_of(1));
}

/// The relay lane has a bound of its own: a send of a call frame waits when
/// the relay lane is full, and a control frame never waits for it.
#[tokio::test]
async fn the_relay_lane_has_its_own_bound_and_a_control_frame_never_waits_for_it() {
    let (writer, mut queued) = FrameWriter::without_thread(SMALL_BOUND);
    for number in 1..=SMALL_BOUND as u64 {
        writer.send(call_of(number)).await;
    }
    let blocked = {
        let writer = writer.clone();
        tokio::spawn(async move { writer.send(call_of(10)).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !blocked.is_finished(),
        "the third call frame waits for room"
    );

    tokio::time::timeout(SEND_WAIT, writer.send(ChildFrame::DeadlineFired(run(9))))
        .await
        .expect("a control frame does not wait for the full relay lane");
    assert_eq!(queued.take().await, ChildFrame::DeadlineFired(run(9)));
    assert_eq!(queued.take().await, call_of(1));
    tokio::time::timeout(SEND_WAIT, blocked)
        .await
        .expect("the waiting call frame goes in once a call frame left")
        .expect("the send ends");
}

/// A result frame whose value has `value_bytes` bytes. The encoder does not check
/// the text of a value.
fn result_with_value(value_bytes: usize) -> ChildFrame {
    ChildFrame::Result(ResultFrame {
        task_id: Uuid::from_u128(5),
        end: RunEnd::Result(ReportedResult::value(&vec![b'x'; value_bytes])),
        started_at: AttemptStart::NotReported,
        rss: RssReading::Unreadable,
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    })
}

/// The writer thread puts on the socket the bytes that the encoder gives for
/// the frame, for an empty value, a value of one byte and a value of 3 MiB.
#[test]
fn the_writer_thread_writes_the_bytes_that_the_encoder_gives() {
    const THREE_MIB: usize = 3 * 1024 * 1024;
    for body_bytes in [0, 1, THREE_MIB] {
        let frame = result_with_value(body_bytes);
        let expected = encode_child_frame(&frame)
            .expect("the frame encodes")
            .to_bytes();
        let (ours, theirs) = UnixStream::pair().expect("a socket pair");
        theirs
            .set_read_timeout(Some(SEND_WAIT))
            .expect("a read timeout");
        let writer = FrameWriter::start(ours, SMALL_BOUND, ProcessExit::Standard)
            .expect("the writer thread starts");
        writer.send_blocking(frame);
        let mut written = vec![0_u8; expected.len()];
        let mut parent = &theirs;
        parent
            .read_exact(&mut written)
            .unwrap_or_else(|error| panic!("{body_bytes} body bytes: {error}"));
        assert!(written == expected, "{body_bytes} body bytes differ");
    }
}

/// The probe process: a child whose writer thread panics at its first frame.
/// In a run of the test suite it returns at once.
#[test]
fn frame_writer_probe() {
    let Some(body) = std::env::var_os(PROBE_ENV) else {
        return;
    };
    if body == PROBE_AFTER_A_BODY {
        note_a_body_began();
    }
    let exit = ProcessExit::Immediate(ExitDrain::OutputOnly);
    let writer = FrameWriter::start_writing(SMALL_BOUND, exit, |_frame| {
        panic!("the frame does not encode")
    })
    .expect("the writer thread starts");
    writer.send_blocking(child_wide_frame());
    std::thread::sleep(PROBE_WAIT);
    std::process::exit(PROBE_LIVED_EXIT_CODE);
}

/// A child with no writer thread can send nothing: the results of its runs and
/// of their neighbours are lost, and the parent sees a child that lives. So a
/// panic of that thread ends the process: with the core-stopped code after a
/// body began in the child, and before that with the code that blames no run.
#[test]
fn a_child_whose_writer_thread_panics_ends_with_the_core_stopped_code() {
    for (body, exit_code) in [
        (PROBE_AFTER_A_BODY, CORE_STOPPED_EXIT_CODE),
        (PROBE_BEFORE_ANY_BODY, DEFECT_BEFORE_ANY_BODY_EXIT_CODE),
    ] {
        let status = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--exact", PROBE_TEST, "--nocapture", "--test-threads=1"])
            .env(PROBE_ENV, body)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("the probe process runs");
        assert_eq!(status.code(), Some(exit_code), "{body}");
    }
}
