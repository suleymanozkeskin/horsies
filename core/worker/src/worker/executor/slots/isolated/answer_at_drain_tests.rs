//! The first answer to an occupant of an isolated slot once the drain deadline
//! of its pool passed: an end that the child sent before the deadline is the
//! answer, and with nothing at hand the deadline is.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::time::Duration;

use super::{first_answer, FirstAnswer};
use crate::worker::executor::protocol::ChildFrame;
use crate::worker::executor::slots::board::PoolBoard;
use crate::worker::executor::slots::scripted::{
    layout, result_frame, send, shell, task, SPAWNER_STOP_WAIT,
};
use crate::worker::executor::supervisor::{
    ChildChannel, FrameWait, MailboxBound, Spawner, SpawnerStopReport, CHILD_KILL_WAIT,
};
use perennial_core_model::core::task::execution::ExecutionMode;

/// The ends that wait in the inbox: a slot that picks the frame or the deadline
/// at random does not take the frame each time.
const ENDS: u64 = 20;
/// The longest wait for the reader of the channel to take them.
const READ_WAIT: Duration = Duration::from_secs(10);

/// The channel of a child that sent `ends` and lives on, with all of them in its
/// inbox.
async fn channel_with(spawner: &Spawner, ends: &[ChildFrame]) -> ChildChannel {
    let script = format!("{}exec sleep 60", send(ends));
    let spawned = spawner
        .handle()
        .spawn(shell(&script))
        .await
        .expect("the child starts");
    let channel = ChildChannel::attach(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::new(ends.len()).expect("the child sends ends")),
        CHILD_KILL_WAIT,
    )
    .expect("the socket joins the runtime");
    let all_read = async {
        while channel.reception().frames_done < ENDS {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(READ_WAIT, all_read)
        .await
        .expect("the reader takes every end");
    channel
}

#[tokio::test]
async fn an_end_that_came_before_the_drain_deadline_is_the_first_answer() {
    let spawner = Spawner::start().expect("the spawner starts");
    let run = task(1, ExecutionMode::Isolated);
    let ends: Vec<ChildFrame> = (0..ENDS).map(|_| result_frame(&run, 1)).collect();
    let mut channel = channel_with(&spawner, &ends).await;
    let board = PoolBoard::new(layout(1, 0, 0));
    board.pass_drain_deadline();

    for end in 1..=ENDS {
        let first = first_answer(&board, &mut channel, None).await;
        assert!(
            matches!(
                first,
                FirstAnswer::Wait(FrameWait::Frame(ChildFrame::Result(_)))
            ),
            "the deadline won over the end {end}, which was at hand"
        );
    }
    let first = first_answer(&board, &mut channel, None).await;
    assert!(
        matches!(first, FirstAnswer::DrainDeadline),
        "the deadline is the answer when nothing is at hand"
    );
    let _exit = channel.dispose_lost().await;
    assert_eq!(
        spawner.stop(SPAWNER_STOP_WAIT),
        SpawnerStopReport::AllReaped
    );
}
