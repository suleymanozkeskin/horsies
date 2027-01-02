//! Tests of the inbox of a channel: the merge of the progress frames of an end
//! path, the bound of the mailbox, the last look at the inbox at the end of a
//! wait, and the reception facts that the reader task keeps. The pure rules
//! first, then real frames through a child that echoes its socket.

use std::collections::VecDeque;
use std::io::Write;
use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use super::channel::{enqueue, Enqueued, ProgressRun};
use super::*;
use crate::worker::executor::protocol::{
    encode_child_frame, BodyEnd, ChildFrame, DeadlineMovedFrame, EndProgressFrame,
    IsolatedEndPathFrame, LoopBlockedFrame, LoopCulprit, NoLeftWork, NoticeBatch, ReportedResult,
    ResultFrame, RunEnd, RunRef, RunStuckFrame, SeatEnd, SharedResultFrame, TimeLeftMicros,
    DIRECT_BODY_BYTES,
};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::reported_work::{
    BlockedWhere, DispatchNumber, LeftoverName, RssReading, StuckWork,
};
use perennial_core_model::events::AttemptStart;

const TEST_WAIT: Duration = Duration::from_secs(10);
/// The bound of the waits that end with a frame in the inbox, on the paused
/// clock of their test.
const LATE_WAIT_BOUND: Duration = Duration::from_secs(30);
/// How many such waits a test makes: a wait that picks one of the two at random
/// does not take the frame each time.
const LATE_WAITS: u64 = 40;

fn run_ref(dispatch: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(dispatch).unwrap(),
        task_id: Uuid::from_u128(u128::from(dispatch)),
    }
}

fn progress(dispatch: u64, work: u64) -> ChildFrame {
    ChildFrame::EndProgress(EndProgressFrame {
        run: run_ref(dispatch),
        work: EndWork::new(work).unwrap(),
    })
}

fn stuck_frame(dispatch: u64) -> ChildFrame {
    ChildFrame::RunStuck(RunStuckFrame {
        run: run_ref(dispatch),
        work: StuckWork::new(1, 0, vec![LeftoverName::cut("job")]).unwrap(),
    })
}

fn result_frame(dispatch: u64) -> ChildFrame {
    result_frame_of(dispatch, ReportedResult::value(b"1"))
}

fn result_frame_of(dispatch: u64, result: ReportedResult) -> ChildFrame {
    ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(dispatch),
        end: SeatEnd::Finished(RunEnd::from(BodyEnd::Result(result))),
        started_at: AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    })
}

/// The end path of the run of the task `task` in an isolated child, with the
/// work count `work`.
fn isolated_end_path(task: u128, work: u64) -> ChildFrame {
    ChildFrame::IsolatedEndPath(IsolatedEndPathFrame {
        task_id: Uuid::from_u128(task),
        work: EndWork::new(work).unwrap(),
    })
}

/// The result of the run of the task `task` in an isolated child.
fn isolated_result(task: u128) -> ChildFrame {
    ChildFrame::Result(ResultFrame {
        task_id: Uuid::from_u128(task),
        end: RunEnd::from(BodyEnd::Result(ReportedResult::of_envelope_text(
            r#"{"__h_task_result__":true,"ok":1,"err":null}"#,
        ))),
        started_at: AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
        rss: RssReading::Unreadable,
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    })
}

fn moved(dispatch: u64, left_micros: u64) -> ChildFrame {
    ChildFrame::DeadlineMoved(DeadlineMovedFrame {
        run: run_ref(dispatch),
        left: TimeLeftMicros::new(left_micros).expect("in bounds"),
    })
}

/// The five frames that the child writes for one run that returned, a
/// parent cancel crossed with, and ended: its progress count and the four
/// frames of the stop and the end.
fn frames_of_one_run(dispatch: u64, work: u64) -> Vec<ChildFrame> {
    vec![
        progress(dispatch, work),
        ChildFrame::CancelFired(run_ref(dispatch)),
        ChildFrame::SecondCancel(run_ref(dispatch)),
        stuck_frame(dispatch),
        result_frame(dispatch),
    ]
}

fn bound_of(seats: usize) -> MailboxBound {
    MailboxBound::for_seats(NonZeroUsize::new(seats).unwrap())
}

fn queue_of(frames: Vec<ChildFrame>) -> VecDeque<ChildFrame> {
    frames.into()
}

// ---------------------------------------------------------------------------
// The merge, as a pure rule
// ---------------------------------------------------------------------------

#[test]
fn a_progress_frame_takes_the_place_of_the_queued_progress_frame_of_its_run() {
    let mut frames = queue_of(vec![progress(1, 10)]);
    assert_eq!(
        enqueue(&mut frames, progress(1, 25), bound_of(1)),
        Enqueued::Merged
    );
    assert_eq!(frames, queue_of(vec![progress(1, 25)]));
}

#[test]
fn a_merged_progress_frame_keeps_its_place_before_the_later_frames_of_other_runs() {
    let mut frames = queue_of(vec![progress(1, 10), ChildFrame::CancelFired(run_ref(2))]);
    assert_eq!(
        enqueue(&mut frames, progress(1, 11), bound_of(2)),
        Enqueued::Merged
    );
    assert_eq!(
        frames,
        queue_of(vec![progress(1, 11), ChildFrame::CancelFired(run_ref(2))])
    );
}

#[test]
fn a_frame_of_another_run_between_two_progress_frames_does_not_stop_the_merge() {
    let mut frames = queue_of(vec![
        progress(1, 10),
        progress(2, 7),
        ChildFrame::DeadlineFired(run_ref(3)),
    ]);
    assert_eq!(
        enqueue(&mut frames, progress(1, 12), bound_of(3)),
        Enqueued::Merged
    );
    assert_eq!(
        enqueue(&mut frames, progress(2, 9), bound_of(3)),
        Enqueued::Merged
    );
    assert_eq!(
        frames,
        queue_of(vec![
            progress(1, 12),
            progress(2, 9),
            ChildFrame::DeadlineFired(run_ref(3)),
        ])
    );
}

#[test]
fn a_frame_of_the_whole_child_between_two_progress_frames_does_not_stop_the_merge() {
    let loop_blocked = ChildFrame::LoopBlocked(LoopBlockedFrame {
        culprit: LoopCulprit::Unknown,
        blocked_micros: 5200000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    });
    let mut frames = queue_of(vec![progress(1, 10), loop_blocked.clone()]);
    assert_eq!(
        enqueue(&mut frames, progress(1, 11), bound_of(1)),
        Enqueued::Merged
    );
    assert_eq!(frames, queue_of(vec![progress(1, 11), loop_blocked]));
}

/// A later frame of the run goes behind the progress frame, so the order of
/// the frames of a run holds. A progress frame behind such a frame is queued
/// as its own frame: the slot refuses it as out of turn.
#[test]
fn a_progress_frame_behind_another_frame_of_its_run_is_queued_not_merged() {
    let mut frames = queue_of(vec![progress(1, 10), ChildFrame::CancelFired(run_ref(1))]);
    assert_eq!(
        enqueue(&mut frames, progress(1, 11), bound_of(1)),
        Enqueued::Queued
    );
    assert_eq!(
        frames,
        queue_of(vec![
            progress(1, 10),
            ChildFrame::CancelFired(run_ref(1)),
            progress(1, 11),
        ])
    );
}

/// A body that waits for its begin sends `deadline_moved` again and again. Only the
/// last one counts, so the frames of one run take one place.
#[test]
fn a_moved_deadline_takes_the_place_of_the_queued_one_of_its_run() {
    let mut frames = queue_of(vec![moved(1, 900), moved(2, 700)]);
    for left in [800, 1_000, 5] {
        assert_eq!(
            enqueue(&mut frames, moved(1, left), bound_of(2)),
            Enqueued::Merged
        );
    }
    assert_eq!(frames, queue_of(vec![moved(1, 5), moved(2, 700)]));
}

/// The frames of a run keep their order: a `deadline_moved` never goes before a
/// frame that the child wrote earlier.
#[test]
fn a_moved_deadline_behind_another_frame_of_its_run_is_queued_not_merged() {
    let mut frames = queue_of(vec![moved(1, 900), progress(1, 3)]);
    assert_eq!(
        enqueue(&mut frames, moved(1, 800), bound_of(1)),
        Enqueued::Queued
    );
    assert_eq!(
        frames,
        queue_of(vec![moved(1, 900), progress(1, 3), moved(1, 800)])
    );
}

#[test]
fn a_progress_frame_with_a_count_that_does_not_grow_is_refused() {
    for work in [10, 9, 0] {
        let mut frames = queue_of(vec![progress(1, 10)]);
        assert_eq!(
            enqueue(&mut frames, progress(1, work), bound_of(1)),
            Enqueued::ProgressNotGrowing(ProgressRun::Shared(run_ref(1))),
            "{work}"
        );
        assert_eq!(frames, queue_of(vec![progress(1, 10)]), "{work}");
    }
}

/// The end path of an isolated run reports as often as the one of a shared run:
/// its frames take one place too.
#[test]
fn an_isolated_end_path_frame_takes_the_place_of_the_queued_one_of_its_run() {
    let mut frames = queue_of(vec![isolated_end_path(1, 0)]);
    assert_eq!(
        enqueue(&mut frames, isolated_end_path(1, 25), bound_of(1)),
        Enqueued::Merged
    );
    assert_eq!(frames, queue_of(vec![isolated_end_path(1, 25)]));
}

#[test]
fn an_isolated_end_path_count_that_does_not_grow_is_refused() {
    for work in [10, 9, 0] {
        let mut frames = queue_of(vec![isolated_end_path(1, 10)]);
        assert_eq!(
            enqueue(&mut frames, isolated_end_path(1, work), bound_of(1)),
            Enqueued::ProgressNotGrowing(ProgressRun::Isolated {
                task_id: Uuid::from_u128(1)
            }),
            "{work}"
        );
        assert_eq!(frames, queue_of(vec![isolated_end_path(1, 10)]), "{work}");
    }
}

/// An isolated child can run the next attempt of the same task: the frames of
/// two attempts stand on both sides of the end of the first one.
#[test]
fn an_isolated_end_path_frame_behind_the_end_of_its_task_is_queued_not_merged() {
    let mut frames = queue_of(vec![isolated_end_path(1, 10), isolated_result(1)]);
    assert_eq!(
        enqueue(&mut frames, isolated_end_path(1, 0), bound_of(1)),
        Enqueued::Queued
    );
    assert_eq!(
        frames,
        queue_of(vec![
            isolated_end_path(1, 10),
            isolated_result(1),
            isolated_end_path(1, 0),
        ])
    );
}

#[test]
fn a_progress_frame_of_a_run_with_no_queued_frame_is_queued() {
    let mut frames = queue_of(vec![progress(2, 3)]);
    assert_eq!(
        enqueue(&mut frames, progress(1, 1), bound_of(2)),
        Enqueued::Queued
    );
    assert_eq!(frames, queue_of(vec![progress(2, 3), progress(1, 1)]));
}

#[test]
fn a_merge_needs_no_room_in_a_full_inbox() {
    let bound = bound_of(1);
    let mut frames: VecDeque<ChildFrame> = (0..bound.get() - 1)
        .map(|_| ChildFrame::CancelFired(run_ref(2)))
        .collect();
    frames.push_back(progress(1, 1));
    assert_eq!(frames.len(), bound.get());
    assert_eq!(
        enqueue(&mut frames, progress(1, 2), bound),
        Enqueued::Merged
    );
    assert_eq!(frames.len(), bound.get());
}

#[test]
fn a_frame_that_needs_room_in_a_full_inbox_is_refused() {
    let bound = bound_of(1);
    let mut frames: VecDeque<ChildFrame> = (0..bound.get())
        .map(|_| ChildFrame::CancelFired(run_ref(2)))
        .collect();
    assert_eq!(
        enqueue(&mut frames, ChildFrame::CancelFired(run_ref(3)), bound),
        Enqueued::Full
    );
    assert_eq!(enqueue(&mut frames, progress(1, 1), bound), Enqueued::Full);
    assert_eq!(frames.len(), bound.get());
}

// ---------------------------------------------------------------------------
// The reception facts, as a pure rule
// ---------------------------------------------------------------------------

#[test]
fn a_channel_starts_idle_with_no_complete_frame() {
    let started = Instant::now();
    assert_eq!(
        Reception::starting(started),
        Reception {
            frames_done: 0,
            state: ReceptionState::Idle {
                last_frame_end: started
            },
        }
    );
}

#[test]
fn bytes_put_a_frame_in_reception_from_the_time_of_the_read() {
    let started = Instant::now();
    let read_at = started + Duration::from_secs(3);
    let mut reception = Reception::starting(started);
    reception.note_bytes(read_at);
    assert_eq!(
        reception,
        Reception {
            frames_done: 0,
            state: ReceptionState::InFrame {
                last_byte_at: read_at
            },
        }
    );
}

#[test]
fn a_complete_frame_is_counted_and_ends_the_reception_at_its_time() {
    let started = Instant::now();
    let end = started + Duration::from_secs(5);
    let mut reception = Reception::starting(started);
    reception.note_bytes(started + Duration::from_secs(1));
    reception.note_frame(end);
    assert_eq!(
        reception,
        Reception {
            frames_done: 1,
            state: ReceptionState::Idle {
                last_frame_end: end
            },
        }
    );
}

#[test]
fn bytes_of_a_next_frame_after_a_complete_frame_keep_the_time_of_their_read() {
    let started = Instant::now();
    let read_at = started + Duration::from_secs(5);
    let mut reception = Reception::starting(started);
    reception.note_bytes(read_at);
    reception.note_frame(read_at);
    reception.note_partial_left(read_at);
    assert_eq!(
        reception,
        Reception {
            frames_done: 1,
            state: ReceptionState::InFrame {
                last_byte_at: read_at
            },
        }
    );
}

// ---------------------------------------------------------------------------
// Real frames through a child that echoes its socket
// ---------------------------------------------------------------------------

/// A bash child that writes back every byte that the parent sends. The
/// spawner appends the socket descriptor, so the script reads it as `$0`.
fn echo_command() -> ChildCommand {
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), r#"exec cat <&"$0" >&"$0""#.into()],
    }
}

fn stop(spawner: Spawner) {
    assert_eq!(spawner.stop(TEST_WAIT), SpawnerStopReport::AllReaped);
}

async fn echo_channel(spawner: &Spawner, seats: usize) -> ChildChannel {
    let spawned = spawner.handle().spawn(echo_command()).await.unwrap();
    ChildChannel::attach(spawned, spawner.handle(), bound_of(seats), CHILD_KILL_WAIT).unwrap()
}

async fn send_all(channel: &mut ChildChannel, frames: &[ChildFrame]) {
    for frame in frames {
        let bytes = encode_child_frame(frame).unwrap().to_bytes();
        channel.send_raw(&bytes).await.unwrap();
    }
}

/// Wait, with no sleep, until the reader has counted `frames_done` frames.
async fn until_counted(channel: &ChildChannel, frames_done: u64) {
    let counted = async {
        while channel.reception().frames_done < frames_done {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(TEST_WAIT, counted)
        .await
        .expect("the reader counts every frame");
}

async fn next_frame(channel: &mut ChildChannel) -> ChildFrame {
    match channel.await_frame(Some(TEST_WAIT)).await {
        FrameWait::Frame(frame) => frame,
        other => panic!("expected a frame, got {other:?}"),
    }
}

/// One seat: three progress frames of its run, then the four frames of its
/// stop and its end, are in the inbox before the slot reads any. The slot
/// sees one progress frame with the last count, then the four frames in
/// order, and the channel is not lost.
#[tokio::test]
async fn one_seat_holds_three_progress_frames_and_the_four_frames_of_its_stop_and_end() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 1).await;
    let mut sent = vec![progress(1, 10), progress(1, 20), progress(1, 30)];
    sent.extend(frames_of_one_run(1, 0).into_iter().skip(1));
    send_all(&mut channel, &sent).await;
    until_counted(&channel, 7).await;

    assert_eq!(next_frame(&mut channel).await, progress(1, 30));
    assert_eq!(
        next_frame(&mut channel).await,
        ChildFrame::CancelFired(run_ref(1))
    );
    assert_eq!(
        next_frame(&mut channel).await,
        ChildFrame::SecondCancel(run_ref(1))
    );
    assert_eq!(next_frame(&mut channel).await, stuck_frame(1));
    assert_eq!(next_frame(&mut channel).await, result_frame(1));
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

/// More progress frames than the mailbox holds, of one run: they merge, so
/// the mailbox never fills.
#[tokio::test]
async fn more_progress_frames_than_the_mailbox_holds_merge_into_one() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 1).await;
    let counts: Vec<u64> = (1..=20).collect();
    let sent: Vec<ChildFrame> = counts.iter().map(|work| progress(1, *work)).collect();
    send_all(&mut channel, &sent).await;
    until_counted(&channel, 20).await;

    assert_eq!(next_frame(&mut channel).await, progress(1, 20));
    assert_eq!(
        channel.await_frame(Some(Duration::from_millis(50))).await,
        FrameWait::Expired
    );
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

/// A worker that stood still reads the `deadline_moved` frames of all the seats of
/// a child whose bodies wait: far more frames than the mailbox holds. They merge, so
/// a correct child is not killed for them.
#[tokio::test]
async fn more_moved_deadlines_than_the_mailbox_holds_merge_into_one_for_each_run() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 2).await;
    let sent: Vec<ChildFrame> = (1..=20)
        .flat_map(|left| [moved(1, left), moved(2, left)])
        .collect();
    assert!(sent.len() > bound_of(2).get());
    send_all(&mut channel, &sent).await;
    until_counted(&channel, 40).await;

    assert_eq!(next_frame(&mut channel).await, moved(1, 20));
    assert_eq!(next_frame(&mut channel).await, moved(2, 20));
    assert_eq!(
        channel.await_frame(Some(Duration::from_millis(50))).await,
        FrameWait::Expired
    );
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

/// A worker that stood still reads the reports of a long end path at once: more
/// frames than the mailbox of an isolated child holds. They merge, so the child
/// is not killed for them, and the result behind them is read.
#[tokio::test]
async fn more_end_path_frames_of_an_isolated_run_than_the_mailbox_holds_merge_into_one() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 1).await;
    let mut sent: Vec<ChildFrame> = (0..20).map(|work| isolated_end_path(1, work)).collect();
    sent.push(isolated_result(1));
    send_all(&mut channel, &sent).await;
    until_counted(&channel, 21).await;

    assert_eq!(next_frame(&mut channel).await, isolated_end_path(1, 19));
    assert_eq!(next_frame(&mut channel).await, isolated_result(1));
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

/// 16 seats, each with its four frames of stop and end and one progress
/// frame: 80 frames, under the bound of 98.
#[tokio::test]
async fn sixteen_seats_each_with_four_frames_and_a_progress_frame_fit_the_mailbox() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 16).await;
    let mut sent = Vec::new();
    for dispatch in 1..=16 {
        sent.extend(frames_of_one_run(dispatch, 100 + dispatch));
    }
    send_all(&mut channel, &sent).await;
    until_counted(&channel, 80).await;

    for expected in &sent {
        assert_eq!(&next_frame(&mut channel).await, expected);
    }
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

/// A progress frame whose count does not grow, behind a progress frame of
/// its run, ends the channel as a protocol violation.
#[tokio::test]
async fn a_progress_count_that_does_not_grow_ends_the_channel_as_a_violation() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 1).await;
    send_all(&mut channel, &[progress(1, 10), progress(1, 10)]).await;
    until_counted(&channel, 2).await;

    let first = channel.await_frame(Some(TEST_WAIT)).await;
    let second = channel.await_frame(Some(TEST_WAIT)).await;
    let lost = [first, second].into_iter().find_map(|wait| match wait {
        FrameWait::Lost(lost) => Some(lost),
        FrameWait::Frame(_) | FrameWait::Expired => None,
    });
    assert_eq!(
        lost.map(|lost| lost.cause),
        Some(LossCause::ProtocolViolation)
    );
    let _ = channel.dispose().await;
    stop(spawner);
}

/// A value that the worker refuses is a bad frame of the child, for a body that
/// is decoded on the thread of the reader and for a large one, which is decoded
/// on a blocking thread. The child is lost as a protocol violation and is
/// killed, and no result comes out of its channel, so nothing is stored.
#[tokio::test]
async fn a_result_whose_value_is_refused_ends_the_channel_as_a_violation() {
    let large = vec![b'x'; DIRECT_BODY_BYTES + 1];
    for plain in [b"not json".as_slice(), &large] {
        let spawner = Spawner::start().unwrap();
        let mut channel = echo_channel(&spawner, 1).await;
        let refused = result_frame_of(1, ReportedResult::value(plain));
        send_all(&mut channel, &[refused]).await;

        match channel.await_frame(Some(TEST_WAIT)).await {
            FrameWait::Lost(lost) => assert_eq!(lost.cause, LossCause::ProtocolViolation),
            other => panic!("{} bytes: expected a loss, got {other:?}", plain.len()),
        }
        let _ = channel.dispose().await;
        stop(spawner);
    }
}

/// Tells its test each notice that the reader of a channel gives on: the reader
/// handled every frame before it.
struct TellsNotices(tokio::sync::mpsc::UnboundedSender<()>);

impl notice_route::NoticeSink for TellsNotices {
    fn offer(&self, _batch: NoticeBatch) {
        self.0.send(()).expect("the test reads its notices");
    }
}

/// The bell of a worker that orders no feed.
struct NoFeedSequencer;

impl notice_route::FeedBell for NoFeedSequencer {
    fn ring(&self) {}
}

/// A child that sleeps, and the end of its socket on which the test writes the
/// frames of the child: they are at the parent once the write returns.
async fn channel_of_the_test(
    spawner: &Spawner,
    notices: tokio::sync::mpsc::UnboundedSender<()>,
) -> (ChildChannel, UnixStream) {
    let sleeping = ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), "exec sleep 60".into()],
    };
    let mut spawned = spawner.handle().spawn(sleeping).await.unwrap();
    let (parent_end, child_end) = UnixStream::pair().unwrap();
    spawned.socket = parent_end;
    let notices = notice_route::NoticeRoute::SinkAndBell(
        Arc::new(TellsNotices(notices)),
        Arc::new(NoFeedSequencer),
    );
    let channel = ChildChannel::attach_routing(
        spawned,
        spawner.handle(),
        bound_of(1),
        CHILD_KILL_WAIT,
        (notices, AttemptRoute::NotServed),
    )
    .unwrap();
    (channel, child_end)
}

/// A busy worker can look at a wait after both a frame and the end of its bound
/// came. The frame came in time: the wait gives it, each time.
#[tokio::test]
async fn a_frame_that_came_before_a_late_look_wins_over_the_end_of_the_bound() {
    let spawner = Spawner::start().unwrap();
    let (told, mut notices) = tokio::sync::mpsc::unbounded_channel();
    let (mut channel, mut child_end) = channel_of_the_test(&spawner, told).await;
    let notice = ChildFrame::NoticeEvents(NoticeBatch::new(1, vec![0]).unwrap());
    tokio::time::pause();

    for number in 1..=LATE_WAITS {
        let frame = ChildFrame::CancelFired(run_ref(number));
        let mut wait = Box::pin(channel.await_frame(Some(LATE_WAIT_BOUND)));
        assert!(futures::poll!(wait.as_mut()).is_pending(), "wait {number}");
        for sent in [&frame, &notice] {
            let bytes = encode_child_frame(sent).unwrap().to_bytes();
            child_end.write_all(&bytes).unwrap();
        }
        notices.recv().await.expect("the reader reads on");
        tokio::time::advance(LATE_WAIT_BOUND * 2).await;

        assert_eq!(wait.await, FrameWait::Frame(frame), "wait {number}");
    }
    tokio::time::resume();
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

#[tokio::test]
async fn a_complete_frame_is_counted_and_leaves_the_reception_idle() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 1).await;
    send_all(&mut channel, &[ChildFrame::CancelFired(run_ref(1))]).await;
    until_counted(&channel, 1).await;

    let reception = channel.reception();
    assert_eq!(reception.frames_done, 1);
    assert!(
        matches!(reception.state, ReceptionState::Idle { .. }),
        "{reception:?}"
    );
    let _ = channel.dispose_lost().await;
    stop(spawner);
}

/// The first half of a frame puts the channel in reception of a frame; the
/// second half completes it.
#[tokio::test]
async fn half_a_frame_is_in_reception_until_its_second_half_arrives() {
    let spawner = Spawner::start().unwrap();
    let mut channel = echo_channel(&spawner, 1).await;
    let bytes = encode_child_frame(&ChildFrame::CancelFired(run_ref(1)))
        .unwrap()
        .to_bytes();
    let (first, second) = bytes.split_at(bytes.len() / 2);
    channel.send_raw(first).await.unwrap();
    let in_frame = async {
        while !matches!(channel.reception().state, ReceptionState::InFrame { .. }) {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(TEST_WAIT, in_frame)
        .await
        .expect("the reader sees the first half");
    assert_eq!(channel.reception().frames_done, 0);

    channel.send_raw(second).await.unwrap();
    until_counted(&channel, 1).await;
    assert!(matches!(
        channel.reception().state,
        ReceptionState::Idle { .. }
    ));
    assert_eq!(
        next_frame(&mut channel).await,
        ChildFrame::CancelFired(run_ref(1))
    );
    let _ = channel.dispose_lost().await;
    stop(spawner);
}
