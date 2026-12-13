//! The child side of the attempt relay: the frame of a call, the reply that
//! names it, the calls in flight of one occupant, a dropped call and the
//! defects of the relay. No writer thread and no socket: the test takes the
//! frames from the lanes of the writer and gives the replies itself.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::FutureExt;
use uuid::Uuid;

use super::link::{FrameWriter, QueuedFrames};
use super::relay::ChildRelay;
use crate::broker::client_family::ClientFamily;
use crate::client::AttemptHandle;
use crate::operations::attempts::{
    AttemptRun, OutputChunk, OutputSeq, RetentionClassId, WriteOutput,
};
use crate::operations::wire::{WireCall, WireReply};
use crate::refusal::{ContractDefect, DefectCause, HorsiesDefect, TaskRunId};
use crate::worker::executor::protocol::{
    AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame, ChildFrame,
    ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};

const WAIT: Duration = Duration::from_secs(10);

fn occupant() -> AttemptOccupant {
    AttemptOccupant::Isolated {
        task_id: Uuid::from_u128(1),
    }
}

fn wire(tag: &str) -> WireCall {
    WireCall {
        meta: format!(r#"{{"op":"write_output","args":{{"tag":"{tag}"}}}}"#).into_bytes(),
        values: Vec::new(),
    }
}

fn answered(tag: &str) -> WireReply {
    WireReply::Answered {
        meta: format!(r#"{{"answer":"{tag}"}}"#).into_bytes(),
        values: Vec::new(),
    }
}

fn reply_to(call_id: AttemptCallId, reply: WireReply) -> AttemptReplyFrame {
    AttemptReplyFrame::new(call_id, &AttemptReply::Reply(reply))
}

/// A relay on a writer with no thread, and the lanes of the writer.
fn relay() -> (ChildRelay, QueuedFrames) {
    let (writer, queued) = FrameWriter::without_thread(64);
    (ChildRelay::new(writer), queued)
}

/// The next call frame in the lanes, and its call number.
async fn next_call(queued: &mut QueuedFrames) -> (AttemptCallId, String) {
    let taken = tokio::time::timeout(WAIT, queued.take())
        .await
        .expect("a call frame is queued");
    let ChildFrame::AttemptCall(call) = taken else {
        panic!("the lanes hold a call frame");
    };
    let tag = String::from_utf8_lossy(call.call_meta()).into_owned();
    (call.call_id, tag)
}

fn spawn_call(handle: &AttemptHandle, tag: &str) -> tokio::task::JoinHandle<WireReply> {
    let handle = handle.clone();
    let call = wire(tag);
    tokio::spawn(async move { handle.run_wire(call, ClientFamily::Rust).await })
}

#[tokio::test]
async fn a_call_leaves_in_one_frame_and_returns_the_reply_that_names_its_number() {
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let call = spawn_call(&handle, "one");

    let (call_id, meta) = next_call(&mut queued).await;
    assert!(meta.contains(r#""tag":"one""#), "{meta}");
    relay.deliver(reply_to(call_id, answered("one")));

    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        answered("one")
    );
    assert_eq!(relay.waiting(), 0);
}

#[tokio::test]
async fn each_reply_goes_to_the_call_that_it_names_whatever_the_order_of_the_replies() {
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let first = spawn_call(&handle, "a");
    let second = spawn_call(&handle, "b");
    let (first_id, first_meta) = next_call(&mut queued).await;
    let (second_id, second_meta) = next_call(&mut queued).await;

    relay.deliver(reply_to(second_id, answered("for the second")));
    relay.deliver(reply_to(first_id, answered("for the first")));

    let tag_of = |meta: &str| {
        if meta.contains(r#""tag":"a""#) {
            "a"
        } else {
            "b"
        }
    };
    let (a_id, b_id) = match tag_of(&first_meta) {
        "a" => (first_id, second_id),
        _ => (second_id, first_id),
    };
    assert_eq!(tag_of(&second_meta) == "a", a_id == second_id);
    let a_reply = tokio::time::timeout(WAIT, first).await.unwrap().unwrap();
    let b_reply = tokio::time::timeout(WAIT, second).await.unwrap().unwrap();
    assert_eq!(
        a_reply,
        answered(if a_id == second_id {
            "for the second"
        } else {
            "for the first"
        })
    );
    assert_eq!(
        b_reply,
        answered(if b_id == second_id {
            "for the second"
        } else {
            "for the first"
        })
    );
}

#[tokio::test]
async fn at_most_the_calls_in_flight_of_an_occupant_wait_for_a_reply_and_a_further_call_waits_in_the_child(
) {
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let calls: Vec<_> = (0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT + 2)
        .map(|index| spawn_call(&handle, &format!("c{index}")))
        .collect();
    let mut sent = Vec::new();
    for _ in 0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT {
        sent.push(next_call(&mut queued).await.0);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(queued.count(), 0, "no further call frame is queued");
    assert_eq!(relay.waiting(), ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT);

    relay.deliver(reply_to(sent[0], answered("done")));
    let (next, _meta) = next_call(&mut queued).await;
    assert!(
        !sent.contains(&next),
        "the call that waited has a new number"
    );
    assert_eq!(relay.waiting(), ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT);

    for call in calls {
        call.abort();
    }
}

#[tokio::test]
async fn the_places_of_one_occupant_are_not_the_places_of_another() {
    let (relay, mut queued) = relay();
    let first = relay.attempt_of(occupant());
    let second = relay.attempt_of(AttemptOccupant::Isolated {
        task_id: Uuid::from_u128(2),
    });
    let mut tasks = Vec::new();
    for index in 0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT + 1 {
        tasks.push(spawn_call(&first, &format!("x{index}")));
    }
    tasks.push(spawn_call(&second, "other"));
    for _ in 0..=ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT {
        let _frame = next_call(&mut queued).await;
    }
    assert_eq!(relay.waiting(), ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT + 1);
    for task in tasks {
        task.abort();
    }
}

#[tokio::test]
async fn a_reply_for_a_call_that_no_longer_waits_is_dropped() {
    let (relay, _queued) = relay();
    relay.deliver(reply_to(AttemptCallId::new(99).unwrap(), answered("late")));
    assert_eq!(relay.waiting(), 0);
}

#[tokio::test]
async fn a_call_that_the_body_drops_leaves_no_entry_and_gives_its_place_back() {
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let calls: Vec<_> = (0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT)
        .map(|index| spawn_call(&handle, &format!("d{index}")))
        .collect();
    for _ in 0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT {
        let _frame = next_call(&mut queued).await;
    }
    for call in calls {
        call.abort();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(relay.waiting(), 0);

    let again = spawn_call(&handle, "after");
    let (id, _meta) = next_call(&mut queued).await;
    relay.deliver(reply_to(id, answered("after")));
    assert_eq!(
        tokio::time::timeout(WAIT, again).await.unwrap().unwrap(),
        answered("after")
    );
}

async fn defect_of_call(
    handle: &AttemptHandle,
    relay: &ChildRelay,
    reply: AttemptReply,
) -> HorsiesDefect {
    let call = {
        let handle = handle.clone();
        tokio::spawn(async move {
            AssertUnwindSafe(handle.run_wire(wire("defect"), ClientFamily::Rust))
                .catch_unwind()
                .await
        })
    };
    while relay.waiting() == 0 {
        tokio::task::yield_now().await;
    }
    let id = AttemptCallId::new(1).unwrap();
    relay.deliver(AttemptReplyFrame::new(id, &reply));
    let outcome = tokio::time::timeout(WAIT, call).await.unwrap().unwrap();
    match outcome {
        Err(payload) => *payload
            .downcast::<HorsiesDefect>()
            .expect("the body raised a horsies defect"),
        Ok(reply) => panic!("the call should have raised a defect, got {reply:?}"),
    }
}

#[tokio::test]
async fn a_parent_defect_reply_raises_the_relayed_call_defect_in_the_body() {
    let (relay, _queued) = relay();
    let handle = relay.attempt_of(occupant());
    let defect = defect_of_call(&handle, &relay, AttemptReply::ParentDefect).await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::RelayedCallFailedInParent
        }
    );
}

#[tokio::test]
async fn a_call_that_waits_when_the_link_ends_and_a_call_after_it_raise_the_link_ended_defect() {
    let (relay, _queued) = relay();
    let handle = relay.attempt_of(occupant());
    let waiting = {
        let handle = handle.clone();
        tokio::spawn(async move {
            AssertUnwindSafe(handle.run_wire(wire("ends"), ClientFamily::Rust))
                .catch_unwind()
                .await
        })
    };
    while relay.waiting() == 0 {
        tokio::task::yield_now().await;
    }
    relay.end();
    let later = tokio::time::timeout(
        WAIT,
        AssertUnwindSafe(handle.run_wire(wire("later"), ClientFamily::Rust)).catch_unwind(),
    )
    .await
    .expect("a call after the end of the link ends at once");
    let waiting = tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    for outcome in [waiting, later] {
        let Err(payload) = outcome else {
            panic!("the call should have raised a defect");
        };
        let defect = payload
            .downcast::<HorsiesDefect>()
            .expect("a horsies defect");
        assert_eq!(
            defect.cause,
            DefectCause::ContractBroken {
                what: ContractDefect::RelayLinkEnded
            }
        );
    }
}

#[tokio::test]
async fn a_typed_operation_on_a_relayed_attempt_raises_the_typed_call_over_relay_defect() {
    let (relay, _queued) = relay();
    let handle = relay.attempt_of(occupant());
    let op = WriteOutput {
        run: AttemptRun {
            run: TaskRunId::new(Uuid::from_u128(1)),
            retention_class: RetentionClassId::new(1).unwrap(),
        },
        seq: OutputSeq::new(1).unwrap(),
        chunk: OutputChunk::new(vec![1]).unwrap(),
    };
    let outcome = AssertUnwindSafe(handle.run(op)).catch_unwind().await;
    let Err(payload) = outcome else {
        panic!("the call should have raised a defect");
    };
    let defect = payload
        .downcast::<HorsiesDefect>()
        .expect("a horsies defect");
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::TypedCallOverRelay
        }
    );
}
