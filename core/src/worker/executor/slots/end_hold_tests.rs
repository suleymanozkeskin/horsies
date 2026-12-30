//! The hold of an attempt end, with no database: an end is held in the held
//! end store with the bytes of its item from the start of its write to the
//! end of its write; an attempt counts in flight with no gap from the
//! moment its child takes the run to the end of its write; an end that
//! writes nothing is never held.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;

use super::pool::{watched_placement, Answer, ReceivedPlacement};
use super::scripted::{ok_envelope, task};
use super::*;
use crate::worker::end_write_span::{write_held_end, HeldEndWrite};
use crate::worker::executor::protocol::ProcessId;
use crate::worker::finalize_batch::{
    EndBatch, EndBatchWriteError, EndBatchWriter, FinalizeBatcher,
};
use crate::worker::held_ends::{held_bytes_of, test_held_ends_on, EndSubject, HeldEnds};
use crate::worker::liveness::{EndPathStopSeen, LivenessState};
use crate::worker::reconnect_flush::LockRegains;
use perennial_core_db::db::WorkDeadline;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::events::AttemptStart;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::terminalization::{
    EndTaskRunBatchOutcome, EndTaskRunItem, EndTaskRunItemOutcome,
};

/// The counts of the store at one step: attempts handed over, ends in transit to
/// their writer, ends held, bytes held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Step {
    handed_over: usize,
    in_transit: usize,
    held: usize,
    held_bytes: u64,
}

fn step_of(ends: &HeldEnds) -> Step {
    let (held, held_bytes) = ends.held();
    Step {
        handed_over: ends.handed_over(),
        in_transit: ends.in_transit(),
        held,
        held_bytes: held_bytes.size_bytes(),
    }
}

/// A batch write that applies every row and keeps the step of `ends` at
/// each send.
#[derive(Clone)]
struct NotingWrite {
    ends: Arc<Mutex<Option<HeldEnds>>>,
    steps: Arc<Mutex<Vec<Step>>>,
}

impl NotingWrite {
    fn new() -> Self {
        Self {
            ends: Arc::new(Mutex::new(None)),
            steps: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn watch(&self, ends: &HeldEnds) {
        *self.ends.lock().expect("the ends lock is not poisoned") = Some(ends.clone());
    }

    fn steps(&self) -> Vec<Step> {
        self.steps
            .lock()
            .expect("the steps lock is not poisoned")
            .clone()
    }
}

impl EndBatchWriter for NotingWrite {
    fn end_write_deadline(&self, span_left: std::time::Duration) -> WorkDeadline {
        WorkDeadline::end_write(std::time::Duration::from_secs(5), span_left)
    }

    async fn write_batch(
        &self,
        batch: &EndBatch,
        _deadline: WorkDeadline,
    ) -> Result<EndTaskRunBatchOutcome, EndBatchWriteError> {
        let watched = self
            .ends
            .lock()
            .expect("the ends lock is not poisoned")
            .clone();
        if let Some(ends) = watched {
            self.steps
                .lock()
                .expect("the steps lock is not poisoned")
                .push(step_of(&ends));
        }
        Ok(EndTaskRunBatchOutcome {
            results: batch
                .items()
                .iter()
                .map(|item| {
                    (
                        item.task_run_id,
                        EndTaskRunItemOutcome::Applied {
                            ended_at: DateTime::<Utc>::UNIX_EPOCH,
                            next_attempt: None,
                            retry_due_at: None,
                            converted_to_result_too_large: false,
                        },
                    )
                })
                .collect(),
            held: Vec::new(),
            emitted_notices: false,
            waited_for_replication: false,
        })
    }
}

fn liveness() -> LivenessState {
    LivenessState::new(CancellationToken::new())
}

fn store_on(state: &LivenessState, batcher: &FinalizeBatcher<NotingWrite>) -> HeldEnds {
    test_held_ends_on(
        state.gate(),
        batcher.regains().clone(),
        std::time::Duration::from_secs(120),
    )
}

fn batcher_on(write: &NotingWrite) -> FinalizeBatcher<NotingWrite> {
    FinalizeBatcher::new(
        write.clone(),
        std::num::NonZeroUsize::MIN,
        64,
        LockRegains::new(),
    )
}

fn completed_item(result: &[u8]) -> EndTaskRunItem {
    let fence = AttemptFence::new(uuid::Uuid::new_v4(), 1, 1, 1).expect("a valid fence");
    EndTaskRunItem::worker_completed(fence, 1, Some(result.to_vec()))
}

/// The write of an end holds it in the store with the bytes of its item
/// while its send runs, and gives the count and the bytes back when the
/// write ends.
#[tokio::test]
async fn the_write_of_an_end_holds_it_with_the_bytes_of_its_item_until_the_write_ends() {
    let write = NotingWrite::new();
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_on(&state, &batcher);
    write.watch(&ends);
    let item = completed_item(b"{\"n\":7}");
    let needed = held_bytes_of(&item);

    let written = write_held_end(&batcher, &ends, item).await;

    assert!(matches!(written, HeldEndWrite::Written(_)), "{written:?}");
    assert_eq!(
        write.steps(),
        vec![Step {
            handed_over: 0,
            in_transit: 0,
            held: 1,
            held_bytes: needed.size_bytes(),
        }]
    );
    assert!(needed.size_bytes() > 0);
    assert_eq!(ends.held(), (0, ByteSize::from_bytes(0)));
}

/// An end that writes nothing (its exit not seen, a lost claim) is never
/// held and sends nothing.
#[tokio::test]
async fn an_end_that_writes_nothing_is_not_held() {
    let state = liveness();
    let ends = test_held_ends_on(
        state.gate(),
        LockRegains::new(),
        std::time::Duration::from_secs(120),
    );
    let writer = OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(
                "postgresql://perennial@127.0.0.1:1/perennial",
                1,
            ),
        ),
        StatementLog::Off,
        1,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(
            "postgresql://perennial@127.0.0.1:1/perennial",
        ),
        ends.clone(),
    );
    let claimed = task(1, ExecutionMode::Isolated);
    for (end, settled) in [
        (
            AttemptEnd::EndUnknown {
                pid: ProcessId::new(7).expect("a pid above zero"),
            },
            Settlement::LeftToRecovery,
        ),
        (
            AttemptEnd::ClaimLost(perennial_core_model::events::LostClaimEnd::ChildKilled),
            Settlement::NotHeld,
        ),
    ] {
        let label = format!("{end:?}");
        assert_eq!(writer.settle(&claimed, end).await, settled, "{label}");
        assert_eq!(ends.ends_in_flight(), 0, "{label}");
    }
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);
}

/// The order of the hand-over: the attempt takes its hand-over when its
/// child takes the run; the slot sends the end and the end is in transit;
/// the writer holds the end, so it is in transit no more, while the hand-over
/// still counts; the hold ends with the write; the hand-over drops after it. At
/// no step after the child took the run is the attempt out of the store.
#[tokio::test]
async fn an_attempt_counts_in_flight_from_its_dispatch_to_the_end_of_its_write() {
    let write = NotingWrite::new();
    let batcher = batcher_on(&write);
    let state = liveness();
    let ends = store_on(&state, &batcher);
    write.watch(&ends);
    let item = completed_item(b"3");
    let subject = EndSubject::TaskRun(item.task_run_id);
    let (watch, receipt) = watched_placement(&ends, subject);
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let mut answer = Answer::watched(sender, watch, ExecutionMode::Isolated);
    assert_eq!(ends.ends_in_flight(), 0);

    answer.child_took_it(ProcessId::new(77).expect("a pid above zero"));
    assert_eq!(ends.handed_over(), 1);
    assert_eq!(ends.in_transit(), 0);

    answer.send(AttemptEnd::Result {
        result: ok_envelope(3),
        start: AttemptStart::Reported {
            started_at: DateTime::<Utc>::UNIX_EPOCH,
        },
    });
    assert_eq!(ends.in_transit(), 1);
    assert_eq!(ends.ends_in_flight(), 1);

    let placement = receipt.placement().await;
    assert!(matches!(placement, ReceivedPlacement::Placed { .. }));
    let end = receiver.await.expect("the slot sent the end");
    assert!(matches!(end, AttemptEnd::Result { .. }));
    let needed = held_bytes_of(&item).size_bytes();
    let written = write_held_end(&batcher, &ends, item).await;
    assert!(matches!(written, HeldEndWrite::Written(_)), "{written:?}");
    assert_eq!(
        ends.ends_in_flight(),
        1,
        "the hand-over counts after the write"
    );
    drop(placement);

    assert_eq!(
        write.steps(),
        vec![Step {
            handed_over: 1,
            in_transit: 0,
            held: 1,
            held_bytes: needed,
        }]
    );
    assert_eq!(ends.ends_in_flight(), 0);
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
/// still counts for liveness. The isolated slot holds the dispatch in its
/// own function, `hold_in_the_beats`, which `run_one` calls.
#[test]
fn each_slot_takes_the_hand_over_while_it_holds_the_dispatch() {
    let isolated = include_str!("isolated.rs");
    assert!(
        function_text(isolated, "fn hold_in_the_beats(").contains(".live.hold("),
        "hold_in_the_beats holds the dispatch"
    );
    let slots = [
        (
            isolated,
            "async fn run_one(",
            "hold_in_the_beats(",
            "drop(held)",
        ),
        (
            include_str!("shared_slot.rs"),
            "async fn send_run(",
            ".live.hold(",
            "drop(held)",
        ),
    ];
    for (source, signature, hold_call, guard_drop) in slots {
        let body = function_text(source, signature);
        let hold = body
            .find(hold_call)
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
