//! The parent side of the attempt relay without a socket or a database: the
//! fence of a call, the calls in flight of one occupant, a call of a run that
//! is not admitted, the reply of a run that ended, and the reply for a child
//! that exited.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::channel::{frame_that_fits, ReplyBound};
use super::relay::{
    Accepted, Admissions, AttemptCallFuture, AttemptCalls, AttemptRoute, ChannelRelay, RelayEnd,
    RelayViolation, ReplyLine, ReplyNotSent,
};
use crate::worker::executor::protocol::{
    AttemptCallFrame, AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame, ParentFrame,
    ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::QueuedAttempt;
use perennial_core_store::test_support::LogCapture;

/// The reply that the fake runner gives.
fn answer() -> AttemptReply {
    AttemptReply::Reply(WireReply::Answered {
        meta: br#"{"answer":{}}"#.to_vec(),
        values: Vec::new(),
    })
}

/// A runner that records the attempt of each call and holds each call until
/// the test gives it a place.
struct GatedRunner {
    seen: Mutex<Vec<QueuedAttempt>>,
    gate: Semaphore,
    started: AtomicUsize,
}

impl GatedRunner {
    fn open() -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            gate: Semaphore::new(usize::MAX >> 4),
            started: AtomicUsize::new(0),
        })
    }

    fn closed() -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            gate: Semaphore::new(0),
            started: AtomicUsize::new(0),
        })
    }
}

impl AttemptCalls for GatedRunner {
    fn run(
        &self,
        run: QueuedAttempt,
        _call: WireCall,
        _run_ended: CancellationToken,
    ) -> AttemptCallFuture<'_> {
        Box::pin(async move {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(run);
            self.started.fetch_add(1, Ordering::SeqCst);
            let place = self.gate.acquire().await.expect("the gate stays open");
            place.forget();
            RelayEnd::Reply(answer())
        })
    }
}

/// The line of a child that records the replies written to it.
#[derive(Clone, Default)]
struct RecordedLine {
    written: Arc<Mutex<Vec<AttemptReplyFrame>>>,
    gone: Arc<AtomicBool>,
}

impl RecordedLine {
    fn written(&self) -> Vec<AttemptReplyFrame> {
        self.written
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl ReplyLine for RecordedLine {
    fn send(
        &self,
        frame: AttemptReplyFrame,
    ) -> Pin<Box<dyn Future<Output = Result<(), ReplyNotSent>> + Send + '_>> {
        Box::pin(async move {
            match self.gone.load(Ordering::SeqCst) {
                true => Err(ReplyNotSent::ChannelGone),
                false => {
                    self.written
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(frame);
                    Ok(())
                }
            }
        })
    }
}

/// The run of the task `task`: its attempt 2, as the step 4 of the workflow
/// run `task + 2000`.
fn admitted_run(task: u128) -> QueuedAttempt {
    QueuedAttempt {
        fence: AttemptFence::new(Uuid::from_u128(task), 11, 3, 2).expect("a fence"),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::from_u128(
            task + 1000,
        )),
        output_limit: perennial_core_model::core::task::OutputLimit::Unlimited,
        step: LoggedStep::Step {
            workflow_run_id: Uuid::from_u128(task + 2000),
            step_seq: 4,
        },
    }
}

/// The id fields of the one kept line whose message holds `text`.
fn ids_of_line(capture: &LogCapture, text: &str) -> [Option<String>; 4] {
    let lines: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.message.contains(text))
        .collect();
    assert_eq!(lines.len(), 1, "one line holds {text:?}: {lines:?}");
    ["task_run_id", "attempt", "workflow_run_id", "step_seq"]
        .map(|name| lines[0].field(name).map(str::to_owned))
}

/// The id fields that a line about the run of `admitted_run(7)` has.
fn ids_of_run_7() -> [Option<String>; 4] {
    [
        Some(Uuid::from_u128(7).to_string()),
        Some("2".to_owned()),
        Some(Uuid::from_u128(2007).to_string()),
        Some("4".to_owned()),
    ]
}

fn occupant(dispatch: u64, task: u128) -> AttemptOccupant {
    AttemptOccupant::Shared {
        dispatch: DispatchNumber::new(dispatch).expect("a dispatch"),
        task_id: Uuid::from_u128(task),
    }
}

fn call_frame(number: u64, occupant: AttemptOccupant) -> AttemptCallFrame {
    AttemptCallFrame::new(
        AttemptCallId::new(number).expect("a call number"),
        occupant,
        &WireCall {
            meta: br#"{"op":"write_output","args":{}}"#.to_vec(),
            values: Vec::new(),
        },
    )
    .expect("a call")
}

struct Setup {
    relay: ChannelRelay<RecordedLine>,
    admissions: Admissions,
    line: RecordedLine,
}

fn setup(runner: Arc<GatedRunner>) -> Setup {
    let admissions = Admissions::default();
    let line = RecordedLine::default();
    let relay = ChannelRelay::new(
        AttemptRoute::Served(runner),
        admissions.clone(),
        line.clone(),
        4242,
    );
    Setup {
        relay,
        admissions,
        line,
    }
}

/// Waits until `count` replies are written, or fails.
async fn until_written(line: &RecordedLine, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while line.written().len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the replies are written");
}

#[tokio::test]
async fn an_admitted_call_runs_with_the_fence_and_the_tree_root_of_its_claim_and_its_reply_is_written(
) {
    let runner = GatedRunner::open();
    let Setup {
        relay,
        admissions,
        line,
    } = setup(Arc::clone(&runner));
    let held = admissions.admit(occupant(1, 7), admitted_run(7));

    assert_eq!(
        relay.accept(call_frame(5, occupant(1, 7))),
        Accepted::Started
    );
    until_written(&line, 1).await;

    let seen = runner
        .seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(seen, vec![admitted_run(7)]);
    let written = line.written();
    assert_eq!(written[0].call_id.get(), 5);
    assert_eq!(written[0].clone().into_reply(), answer());
    drop(held);
}

#[tokio::test]
async fn a_call_of_a_run_that_is_not_admitted_runs_nothing_and_gets_a_parent_defect() {
    let runner = GatedRunner::open();
    let Setup { relay, line, .. } = setup(Arc::clone(&runner));

    assert_eq!(
        relay.accept(call_frame(1, occupant(1, 7))),
        Accepted::NotAdmitted
    );
    until_written(&line, 1).await;

    assert_eq!(runner.started.load(Ordering::SeqCst), 0);
    assert_eq!(
        line.written()[0].clone().into_reply(),
        AttemptReply::ParentDefect
    );
}

/// The isolated run of the task `task` under the claim `claim_generation`.
fn isolated_occupant(task: u128, claim_generation: i64) -> AttemptOccupant {
    AttemptOccupant::Isolated {
        task_id: Uuid::from_u128(task),
        claim_generation,
    }
}

/// An isolated child runs the attempts of one task run after each other. A call
/// that the first one left behind in the process comes while the second one
/// runs: it runs nothing under the fence of the second one, and it takes none of
/// its places.
#[tokio::test]
async fn a_call_that_an_earlier_attempt_left_behind_does_not_run_as_the_attempt_of_the_child() {
    let runner = GatedRunner::closed();
    let Setup {
        relay,
        admissions,
        line,
    } = setup(Arc::clone(&runner));
    let ended = admissions.admit(isolated_occupant(7, 11), admitted_run(7));
    drop(ended);
    let _next = admissions.admit(isolated_occupant(7, 12), admitted_run(7));

    assert_eq!(
        relay.accept(call_frame(1, isolated_occupant(7, 11))),
        Accepted::NotAdmitted
    );
    until_written(&line, 1).await;
    assert_eq!(
        line.written()[0].clone().into_reply(),
        AttemptReply::ParentDefect
    );
    assert_eq!(runner.started.load(Ordering::SeqCst), 0);
    for number in 0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT as u64 {
        assert_eq!(
            relay.accept(call_frame(2 + number, isolated_occupant(7, 12))),
            Accepted::Started,
            "the attempt that runs has all its places"
        );
    }
    runner
        .gate
        .add_permits(ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT);
}

#[tokio::test]
async fn a_child_that_makes_no_relayed_call_and_makes_one_breaks_the_protocol() {
    let admissions = Admissions::default();
    let relay = ChannelRelay::new(
        AttemptRoute::NotServed,
        admissions,
        RecordedLine::default(),
        4242,
    );
    assert_eq!(
        relay.accept(call_frame(1, occupant(1, 7))),
        Accepted::Violation(RelayViolation::NotServed)
    );
}

#[tokio::test]
async fn a_call_past_the_calls_in_flight_of_its_occupant_breaks_the_protocol_and_a_reply_makes_room(
) {
    let runner = GatedRunner::closed();
    let Setup {
        relay,
        admissions,
        line,
    } = setup(Arc::clone(&runner));
    let _held = admissions.admit(occupant(1, 7), admitted_run(7));
    for number in 1..=ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT as u64 {
        assert_eq!(
            relay.accept(call_frame(number, occupant(1, 7))),
            Accepted::Started
        );
    }

    let one_more = ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT as u64 + 1;
    assert_eq!(
        relay.accept(call_frame(one_more, occupant(1, 7))),
        Accepted::Violation(RelayViolation::CallsOverBound)
    );

    runner.gate.add_permits(1);
    until_written(&line, 1).await;
    assert_eq!(
        relay.accept(call_frame(one_more + 1, occupant(1, 7))),
        Accepted::Started,
        "a reply gave its place back"
    );
    runner
        .gate
        .add_permits(ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT);
}

#[tokio::test]
async fn the_calls_in_flight_of_one_occupant_do_not_count_against_another() {
    let runner = GatedRunner::closed();
    let Setup {
        relay, admissions, ..
    } = setup(Arc::clone(&runner));
    let _first = admissions.admit(occupant(1, 7), admitted_run(7));
    let _second = admissions.admit(occupant(2, 8), admitted_run(8));
    for number in 1..=ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT as u64 {
        assert_eq!(
            relay.accept(call_frame(number, occupant(1, 7))),
            Accepted::Started
        );
    }
    assert_eq!(
        relay.accept(call_frame(100, occupant(2, 8))),
        Accepted::Started
    );
    runner
        .gate
        .add_permits(ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT + 1);
}

/// A thread that outlives its attempt waits for the reply of a call that it made
/// before the end.
#[tokio::test]
async fn the_reply_of_a_run_that_ended_before_its_reply_goes_to_the_child() {
    let runner = GatedRunner::closed();
    let Setup {
        relay,
        admissions,
        line,
    } = setup(Arc::clone(&runner));
    let held = admissions.admit(occupant(1, 7), admitted_run(7));
    assert_eq!(
        relay.accept(call_frame(1, occupant(1, 7))),
        Accepted::Started
    );
    while runner.started.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }

    drop(held);
    runner.gate.add_permits(1);
    until_written(&line, 1).await;
    assert_eq!(line.written().len(), 1);
}

#[tokio::test]
async fn the_reply_for_a_child_that_exited_is_dropped_and_logged_and_the_call_ran_to_its_end() {
    let capture = LogCapture::new();
    let _capturing = capture.set_default();
    let runner = GatedRunner::closed();
    let Setup {
        relay,
        admissions,
        line,
    } = setup(Arc::clone(&runner));
    let _held = admissions.admit(occupant(1, 7), admitted_run(7));
    assert_eq!(
        relay.accept(call_frame(1, occupant(1, 7))),
        Accepted::Started
    );
    while runner.started.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }

    line.gone.store(true, Ordering::SeqCst);
    runner.gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(line.written().is_empty());
    assert_eq!(
        ids_of_line(&capture, "the child of a relayed call is gone"),
        ids_of_run_7(),
        "the line of the drop names the task run, its attempt and its step"
    );
    assert_eq!(runner.started.load(Ordering::SeqCst), 1, "the call ran");
}

#[tokio::test]
async fn the_admission_of_a_run_ends_with_its_guard_and_a_later_admission_of_the_same_seat_stays() {
    let admissions = Admissions::default();
    let first = admissions.admit(occupant(1, 7), admitted_run(7));
    assert_eq!(admissions.count(), 1);
    let second = admissions.admit(occupant(1, 7), admitted_run(9));
    drop(first);
    assert_eq!(
        admissions.count(),
        1,
        "the older guard keeps the newer entry"
    );
    drop(second);
    assert_eq!(admissions.count(), 0);
}

/// The reply of a call with `values` bytes of value area.
fn reply_with_values(values: usize) -> AttemptReplyFrame {
    AttemptReplyFrame::new(
        AttemptCallId::new(1).expect("a call number"),
        &AttemptReply::Reply(WireReply::Answered {
            meta: br#"{"answer":{}}"#.to_vec(),
            values: vec![b'x'; values],
        }),
    )
}

/// The reply that a parent writes: the reply of the frame inside it.
fn reply_written(frame: ParentFrame) -> AttemptReply {
    let ParentFrame::AttemptReply(reply) = frame else {
        panic!("the parent wrote a frame that is no reply: {frame:?}");
    };
    reply.into_reply()
}

/// A reply that does not fit a frame is not written: the child gets the
/// reply `parent_defect`, so its call does not wait for ever. The bound is
/// small so that the test needs no reply of a megabyte.
#[test]
fn a_reply_that_does_not_fit_a_frame_is_answered_with_parent_defect() {
    let small = ReplyBound {
        meta_bytes: ReplyBound::PROTOCOL.meta_bytes,
        body_bytes: 64,
    };
    let written = reply_written(frame_that_fits(reply_with_values(200), small));
    assert_eq!(written, AttemptReply::ParentDefect);
}

/// A reply that fits the bound is written as it is, whatever its size is
/// against a smaller bound.
#[test]
fn a_reply_that_fits_a_frame_is_written_as_it_is() {
    let small = ReplyBound {
        meta_bytes: ReplyBound::PROTOCOL.meta_bytes,
        body_bytes: 64,
    };
    let fitting = reply_with_values(20);
    let written = reply_written(frame_that_fits(fitting.clone(), small));
    assert_eq!(written, fitting.into_reply());
}

/// The bound of the metadata of a frame holds too.
#[test]
fn a_reply_whose_frame_metadata_is_over_its_bound_is_answered_with_parent_defect() {
    let small = ReplyBound {
        meta_bytes: 8,
        body_bytes: ReplyBound::PROTOCOL.body_bytes,
    };
    let written = reply_written(frame_that_fits(reply_with_values(0), small));
    assert_eq!(written, AttemptReply::ParentDefect);
}

/// A runner that answers as the relay of the worker does for a call whose run
/// ended while the call waited for one of the relay places.
struct RunEndedFirstRunner;

impl AttemptCalls for RunEndedFirstRunner {
    fn run(
        &self,
        _run: QueuedAttempt,
        _call: WireCall,
        _run_ended: CancellationToken,
    ) -> AttemptCallFuture<'_> {
        Box::pin(async move { RelayEnd::RunEndedFirst })
    }
}

/// The child waits for the reply of each call that it sent, with no bound. So a
/// call whose run ended while it waited for its place gets a reply frame too:
/// a thread or a task of the body that outlives the run does not wait for ever.
#[tokio::test]
async fn a_call_whose_run_ended_while_it_waited_for_its_place_gets_a_reply() {
    let admissions = Admissions::default();
    let line = RecordedLine::default();
    let relay = ChannelRelay::new(
        AttemptRoute::Served(Arc::new(RunEndedFirstRunner)),
        admissions.clone(),
        line.clone(),
        4242,
    );
    let _held = admissions.admit(occupant(1, 7), admitted_run(7));
    assert_eq!(
        relay.accept(call_frame(1, occupant(1, 7))),
        Accepted::Started
    );

    let replied = tokio::time::timeout(Duration::from_secs(2), async {
        while line.written().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    assert!(
        replied.is_ok(),
        "the call got no reply frame within 2 s; the child waits for it with no bound"
    );
    assert_eq!(
        line.written(),
        vec![AttemptReplyFrame::new(
            AttemptCallId::new(1).expect("a call number"),
            &AttemptReply::ParentDefect
        )]
    );
}

/// A runner with a defect of its own.
struct PanickingRunner;

impl AttemptCalls for PanickingRunner {
    fn run(
        &self,
        _run: QueuedAttempt,
        _call: WireCall,
        _run_ended: CancellationToken,
    ) -> AttemptCallFuture<'_> {
        Box::pin(async move { panic!("the runner of the test panics") })
    }
}

/// A panic of the runner is answered too: the call gets `parent_defect`.
#[tokio::test]
async fn a_call_whose_runner_panics_gets_a_parent_defect() {
    let admissions = Admissions::default();
    let line = RecordedLine::default();
    let relay = ChannelRelay::new(
        AttemptRoute::Served(Arc::new(PanickingRunner)),
        admissions.clone(),
        line.clone(),
        4242,
    );
    let _held = admissions.admit(occupant(1, 7), admitted_run(7));
    assert_eq!(
        relay.accept(call_frame(1, occupant(1, 7))),
        Accepted::Started
    );
    until_written(&line, 1).await;
    assert_eq!(
        line.written(),
        vec![AttemptReplyFrame::new(
            AttemptCallId::new(1).expect("a call number"),
            &AttemptReply::ParentDefect
        )]
    );
}
