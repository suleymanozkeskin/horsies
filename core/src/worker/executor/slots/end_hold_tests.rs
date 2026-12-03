//! The hold of an attempt end, with no database: the read builds the stored
//! envelope once and holds the end with its bytes; an attempt is held for
//! liveness with no gap from the moment its child takes the run to the end
//! of its write, and the hold of the end drops inside the write.

use std::sync::Mutex;

use chrono::{DateTime, Utc};

use super::outcome::{read_attempt_end, EndView, EndWrites, ReadEnd, ReadHolding};
use super::pool::{watched_placement, Answer};
use super::scripted::{ok_envelope, task};
use super::*;
use crate::broker::claims::ClaimRead;
use crate::core::config::payload::PayloadPolicy;
use crate::core::config::ByteSize;
use crate::core::lifecycle::AttemptPlacement;
use crate::events::AttemptStart;
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::end_write_span::{EndHold, EndHolding, EndWriteSpan};
use crate::worker::executor::protocol::ProcessId;
use crate::worker::held_ends::HeldEnds;
use crate::worker::worker::follow_attempt;

fn reported(envelope: crate::worker::executor::protocol::ResultEnvelopeText) -> AttemptEnd {
    AttemptEnd::Result {
        envelope,
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    }
}

fn read_with(holding: &EndHolding, end: AttemptEnd) -> ReadEnd {
    read_attempt_end(
        &task(1, ExecutionClass::Isolated),
        end,
        &PayloadPolicy::default(),
        &ReadHolding {
            holding,
            telemetry: &WorkerTelemetry::Off,
        },
    )
}

/// The read of a success builds its stored envelope once and holds the end
/// with the byte length of that envelope, for the span `Until`.
#[tokio::test]
async fn the_read_of_a_success_builds_its_envelope_once_and_holds_its_bytes() {
    let holding = super::outcome::test_holding();
    let read = read_with(&holding, reported(ok_envelope(3)));
    let ReadEnd::Result { result, .. } = &read else {
        panic!("a reported result reads as a result");
    };
    let envelope = result
        .success_envelope()
        .expect("a success holds its stored envelope");
    assert_eq!(
        &**envelope,
        r#"{"__h_task_result__":true,"ok":3,"err":null}"#
    );
    assert!(result.hold().is_held());
    assert_eq!(
        result.hold().span(),
        EndWriteSpan::Until(super::outcome::TEST_END_WRITE_SPAN)
    );
    let length = u64::try_from(envelope.len()).expect("a short envelope");
    assert_eq!(holding.ends().held(), (1, ByteSize::from_bytes(length)));
    drop(read);
    assert_eq!(holding.ends().held(), (0, ByteSize::from_bytes(0)));
}

/// A worker with no held results budget holds no end: the read gives the
/// one send, and the held ends stay empty.
#[tokio::test]
async fn the_read_without_a_budget_gives_one_send() {
    let holding = super::outcome::test_holding_without_budget();
    let read = read_with(&holding, reported(ok_envelope(3)));
    let ReadEnd::Result { result, .. } = &read else {
        panic!("a reported result reads as a result");
    };
    assert!(matches!(result.hold(), EndHold::NotHeld { .. }));
    assert_eq!(result.hold().span(), EndWriteSpan::SingleSend);
    assert!(result.success_envelope().is_some());
    assert_eq!(holding.ends().held(), (0, ByteSize::from_bytes(0)));
    // The end counts for liveness until its one send ends, when the write
    // drops its hold.
    assert!(holding.ends().holds_any());
    drop(read);
    assert!(!holding.ends().holds_any());
}

/// A task error moves its reported envelope into its failed attempt once,
/// before the first send: the command that every send borrows holds the
/// text that the child reported, not a copy of it.
#[tokio::test]
async fn a_task_error_moves_its_envelope_into_the_command_of_its_sends() {
    let holding = super::outcome::test_holding();
    let error = crate::core::task::error::TaskError::custom("MY_OWN_CODE", "boom")
        .expect("a code of the task's own");
    let text = serde_json::to_string(
        &crate::core::task::result::TaskResult::<serde_json::Value>::Err(error),
    )
    .expect("a task error encodes");
    let read = read_with(
        &holding,
        reported(crate::worker::executor::protocol::ResultEnvelopeText::new(
            text,
        )),
    );
    let ReadEnd::Result { result, .. } = read else {
        panic!("a reported result reads as a result");
    };
    let reported_text = result
        .task_error_envelope()
        .expect("a task error keeps its envelope")
        .block(0)
        .expect("an owned envelope is one block")
        .as_ptr();
    let command = result
        .task_error_command(
            &task(1, ExecutionClass::Isolated),
            "worker-1",
            AttemptPlacement::NotObserved,
        )
        .expect("a task error writes a failed attempt");
    assert!(
        std::ptr::eq(command.result_json.as_ptr(), reported_text),
        "the command holds a copy of the reported envelope"
    );
}

/// An end that writes nothing (an operator cancel, a lost claim, an end not
/// known, a task that reached no child) is not held.
#[tokio::test]
async fn an_end_that_writes_nothing_is_not_held() {
    let holding = super::outcome::test_holding();
    for end in [
        AttemptEnd::Cancelled(CancelledEnd::ChildKilled),
        AttemptEnd::ClaimLost(crate::events::LostClaimEnd::ChildKilled),
        AttemptEnd::EndUnknown {
            pid: ProcessId::new(7).expect("a pid above zero"),
        },
        AttemptEnd::NotDispatched(NotRunCause::QueueFull),
    ] {
        let _read = read_with(&holding, end);
        assert_eq!(holding.ends().held(), (0, ByteSize::from_bytes(0)));
    }
}

/// What the held ends held at each step of one attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Step {
    handed_over: usize,
    held: usize,
}

fn step_of(ends: &HeldEnds) -> Step {
    Step {
        handed_over: ends.handed_over(),
        held: ends.held().0,
    }
}

/// A writer that holds each end as the outcome writer does, writes nothing,
/// and notes what the held ends hold at its read and at its write.
struct NotingWriter {
    holding: EndHolding,
    steps: Mutex<Vec<(&'static str, Step)>>,
}

impl NotingWriter {
    fn note(&self, at: &'static str) {
        self.steps
            .lock()
            .expect("the steps lock is not poisoned")
            .push((at, step_of(self.holding.ends())));
    }
}

impl EndWrites for NotingWriter {
    type Read = ReadEnd;

    fn read_end(&self, task: &ClaimedTask, end: AttemptEnd) -> ReadEnd {
        self.note("before the read");
        let read = read_attempt_end(
            task,
            end,
            &PayloadPolicy::default(),
            &ReadHolding {
                holding: &self.holding,
                telemetry: &WorkerTelemetry::Off,
            },
        );
        self.note("after the read");
        read
    }

    fn view(read: &ReadEnd) -> EndView<'_> {
        read.view()
    }

    async fn write_end(
        &self,
        _task: &ClaimedTask,
        read: ReadEnd,
        _placement: AttemptPlacement,
    ) -> Settlement {
        self.note("in the write");
        drop(read);
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    }
}

/// The order of the hand-over: the attempt takes its hand-over when its
/// child takes the run (the slot still holds the dispatch guard then); the
/// guard drops and the end is sent; the writer reads the end and takes its
/// ticket while the hand-over still counts; the hand-over drops after the
/// read; the ticket drops inside the write. At no step after the child took
/// the run are both counts zero, so the liveness watchdog never sees the
/// attempt as not held.
#[tokio::test]
async fn an_attempt_is_held_from_its_dispatch_to_the_end_of_its_write() {
    let holding = super::outcome::test_holding();
    let ends = holding.ends().clone();
    let (watch, receipt) = watched_placement(&ends);
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let mut answer = Answer::watched(sender, watch, ExecutionClass::Isolated);
    assert_eq!(
        step_of(&ends),
        Step {
            handed_over: 0,
            held: 0
        }
    );
    assert!(!ends.holds_any());

    answer.child_took_it(ProcessId::new(77).expect("a pid above zero"));
    assert_eq!(
        step_of(&ends),
        Step {
            handed_over: 1,
            held: 0
        }
    );
    // The slot drops its dispatch guard when it reads the end, then sends
    // the end: the hand-over still counts, and the end is in transit for the
    // claim gate until its read.
    answer.send(reported(ok_envelope(3)));
    assert!(ends.holds_any());
    assert_eq!(ends.in_transit(), 1);

    let writer = NotingWriter {
        holding,
        steps: Mutex::new(Vec::new()),
    };
    let claimed = task(1, ExecutionClass::Isolated);
    let settled = follow_attempt(
        &writer,
        &WorkerTelemetry::Off,
        &claimed,
        ClaimRead::now(),
        receipt,
        Submitted::Queued(receiver),
    )
    .await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );
    let steps = writer
        .steps
        .into_inner()
        .expect("the steps lock is not poisoned");
    assert_eq!(
        steps,
        vec![
            (
                "before the read",
                Step {
                    handed_over: 1,
                    held: 0
                }
            ),
            (
                "after the read",
                Step {
                    handed_over: 1,
                    held: 1
                }
            ),
            (
                "in the write",
                Step {
                    handed_over: 0,
                    held: 1
                }
            ),
        ]
    );
    assert_eq!(
        step_of(&ends),
        Step {
            handed_over: 0,
            held: 0
        }
    );
    assert_eq!(ends.in_transit(), 0);
}

/// The text of `function` in `source`: from its signature to the next
/// function at the start of a line.
fn function_text<'a>(source: &'a str, signature: &str) -> &'a str {
    let start = source
        .find(signature)
        .unwrap_or_else(|| panic!("the source has no {signature}"));
    let rest = &source[start..];
    let end = rest[signature.len()..]
        .find("\nasync fn ")
        .or_else(|| rest[signature.len()..].find("\nfn "))
        .map_or(rest.len(), |end| end + signature.len());
    &rest[..end]
}

/// In each slot that runs a task, the attempt takes its hand-over (the
/// placement notice of `child_took_it`) after the dispatch guard is held
/// and before any path drops it: the hand-over starts while the dispatch
/// still counts for liveness.
#[test]
fn each_slot_takes_the_hand_over_while_it_holds_the_dispatch() {
    let slots = [
        (
            include_str!("isolated.rs"),
            "async fn run_one(",
            "drop(held)",
        ),
        (
            include_str!("shared_slot.rs"),
            "async fn send_run(",
            "drop(held)",
        ),
    ];
    for (source, signature, guard_drop) in slots {
        let body = function_text(source, signature);
        let hold = body
            .find(".live.hold(")
            .unwrap_or_else(|| panic!("{signature} holds a dispatch"));
        let took = body
            .find("answer.child_took_it(")
            .unwrap_or_else(|| panic!("{signature} tells the placement"));
        assert!(
            hold < took,
            "{signature}: the hand-over comes after the hold"
        );
        let before_took = &body[..took];
        assert!(
            !before_took.contains(guard_drop),
            "{signature}: the dispatch guard drops before the hand-over"
        );
    }
}

/// The read of an unconfirmed start holds the release of its unstarted
/// attempt as an end, with no bytes, for the span `Until`, and shows it as
/// the stop it is; the hold drops with the read. No other stop before
/// RUNNING is held.
#[tokio::test]
async fn the_read_of_an_unconfirmed_start_holds_its_release() {
    use crate::worker::executor::protocol::StopReason;
    let holding = super::outcome::test_holding();
    let read = read_with(
        &holding,
        AttemptEnd::StoppedBeforeRunning(StopReason::OwnershipUnconfirmed),
    );
    let ReadEnd::StartNotConfirmed { hold } = &read else {
        panic!("an unconfirmed start reads as the release of its unstarted attempt");
    };
    assert!(hold.hold().is_held());
    assert_eq!(
        hold.hold().span(),
        EndWriteSpan::Until(super::outcome::TEST_END_WRITE_SPAN)
    );
    assert_eq!(holding.ends().held(), (1, ByteSize::from_bytes(0)));
    assert_eq!(
        read.view(),
        EndView::StoppedBeforeRunning(StopReason::OwnershipUnconfirmed)
    );
    drop(read);
    assert_eq!(holding.ends().held(), (0, ByteSize::from_bytes(0)));

    for reason in [
        StopReason::ClaimLost,
        StopReason::WorkflowStopped,
        StopReason::TaskExpired,
        StopReason::NodeNotLinked,
        StopReason::OrphanCancelled,
    ] {
        let read = read_with(&holding, AttemptEnd::StoppedBeforeRunning(reason));
        assert!(
            matches!(read, ReadEnd::StoppedBeforeRunning(read_reason) if read_reason == reason),
            "{reason:?}"
        );
        assert_eq!(
            holding.ends().held(),
            (0, ByteSize::from_bytes(0)),
            "{reason:?}"
        );
    }
}
