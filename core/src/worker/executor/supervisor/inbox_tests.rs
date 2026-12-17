//! Tests of the inbox of a channel: the merge of `end_progress` frames, the
//! bound of the mailbox, and the reception facts that the reader task keeps.
//! The pure rules first, then real frames through a child that echoes its
//! socket.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use super::channel::{enqueue, Enqueued};
use super::*;
use crate::events::AttemptStart;
use crate::worker::executor::protocol::{
    encode_child_frame, BlockedWhere, BodyEnd, ChildAfterFrame, ChildFrame, DispatchNumber,
    EndProgressFrame, EndWork, LeftoverName, LoopBlockedFrame, LoopCulprit, ResultEnvelopeText,
    RssReading, RunEnd, RunRef, RunStuckFrame, SeatEnd, SharedResultFrame, StuckWork,
};

const TEST_WAIT: Duration = Duration::from_secs(10);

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
    ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(dispatch),
        end: SeatEnd::Finished(RunEnd::from(BodyEnd::Result(ResultEnvelopeText::new(
            r#"{"__h_task_result__":true,"ok":1,"err":null}"#.to_owned(),
        )))),
        started_at: AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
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

#[test]
fn a_progress_frame_with_a_count_that_does_not_grow_is_refused() {
    for work in [10, 9, 0] {
        let mut frames = queue_of(vec![progress(1, 10)]);
        assert_eq!(
            enqueue(&mut frames, progress(1, work), bound_of(1)),
            Enqueued::ProgressNotGrowing(run_ref(1)),
            "{work}"
        );
        assert_eq!(frames, queue_of(vec![progress(1, 10)]), "{work}");
    }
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
        program: crate::test_support::SCRIPT_SHELL.into(),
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

/// 16 seats, each with its four frames of stop and end and one progress
/// frame: 80 frames, under the bound of 82.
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
