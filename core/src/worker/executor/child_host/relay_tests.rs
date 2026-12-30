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

use super::relay::ChildRelay;
use crate::worker::executor::child_host::frame_writer::{FrameWriter, QueuedFrames};
use crate::worker::executor::protocol::{
    AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame, ChildFrame,
    ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, PerennialDefect, Refusal, RefusalKind, TaskRunId,
};
use perennial_core_operations::client_calls::attempt::AttemptHandle;
use perennial_core_operations::operations::attempts::{
    AttemptRun, OutputChunk, RetentionClassId, WriteOutput, OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM,
};
use perennial_core_operations::operations::wire::refusal_read::read_refusal;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::CallName;

const WAIT: Duration = Duration::from_secs(10);

fn occupant() -> AttemptOccupant {
    AttemptOccupant::Isolated {
        task_id: Uuid::from_u128(1),
        claim_generation: 1,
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
        claim_generation: 1,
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
async fn a_sent_call_that_the_body_drops_keeps_its_place_until_the_parent_replies() {
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let calls: Vec<_> = (0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT)
        .map(|index| spawn_call(&handle, &format!("d{index}")))
        .collect();
    let mut sent = Vec::new();
    for _ in 0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT {
        sent.push(next_call(&mut queued).await.0);
    }
    for call in calls {
        call.abort();
        assert!(call.await.is_err(), "the body dropped the call");
    }

    let again = spawn_call(&handle, "after");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        queued.count(),
        0,
        "the parent still counts the calls that the body dropped, so a further call waits in the child"
    );

    relay.deliver(reply_to(sent[0], answered("late")));
    let (id, _meta) = next_call(&mut queued).await;
    relay.deliver(reply_to(id, answered("after")));
    assert_eq!(
        tokio::time::timeout(WAIT, again).await.unwrap().unwrap(),
        answered("after")
    );
}

#[tokio::test]
async fn a_call_that_the_body_drops_before_its_frame_is_queued_gives_its_place_back() {
    let (writer, mut queued) = FrameWriter::without_thread(1);
    let relay = ChildRelay::new(writer);
    let other = relay.attempt_of(AttemptOccupant::Isolated {
        task_id: Uuid::from_u128(2),
        claim_generation: 1,
    });
    let first = spawn_call(&other, "fills the lane");
    while queued.count() == 0 {
        tokio::task::yield_now().await;
    }

    let handle = relay.attempt_of(occupant());
    let calls: Vec<_> = (0..ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT)
        .map(|index| spawn_call(&handle, &format!("n{index}")))
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    for call in calls {
        call.abort();
        assert!(call.await.is_err(), "the body dropped the call");
    }
    assert_eq!(relay.waiting(), 1, "only the call of the other run is held");

    let (first_id, _meta) = next_call(&mut queued).await;
    let again = spawn_call(&handle, "after");
    let (id, meta) = next_call(&mut queued).await;
    assert!(meta.contains(r#""tag":"after""#), "{meta}");
    relay.deliver(reply_to(first_id, answered("first")));
    relay.deliver(reply_to(id, answered("after")));
    assert_eq!(
        tokio::time::timeout(WAIT, again).await.unwrap().unwrap(),
        answered("after")
    );
    let _first = tokio::time::timeout(WAIT, first).await.unwrap().unwrap();
}

#[tokio::test]
async fn the_calls_that_a_body_dropped_leave_the_table_when_its_attempt_is_gone() {
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let call = spawn_call(&handle, "dropped");
    let _frame = next_call(&mut queued).await;
    call.abort();
    assert!(call.await.is_err(), "the body dropped the call");
    drop(handle);
    assert_eq!(relay.waiting(), 0);
}

async fn defect_of_call(
    handle: &AttemptHandle,
    relay: &ChildRelay,
    reply: AttemptReply,
) -> PerennialDefect {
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
            .downcast::<PerennialDefect>()
            .expect("the body raised a Perennial defect"),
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
            .downcast::<PerennialDefect>()
            .expect("a Perennial defect");
        assert_eq!(
            defect.cause,
            DefectCause::ContractBroken {
                what: ContractDefect::RelayLinkEnded
            }
        );
    }
}

fn write_output() -> WriteOutput {
    WriteOutput {
        run: AttemptRun {
            run: TaskRunId::new(Uuid::from_u128(1)),
            retention_class: RetentionClassId::new(1).unwrap(),
        },
        chunk: OutputChunk::new(vec![1]).unwrap(),
    }
}

/// The reply that the parent writes for the answer `answer` of a call.
fn answer_reply(answer: &serde_json::Value, values: Vec<u8>) -> WireReply {
    WireReply::Answered {
        meta: serde_json::to_vec(&serde_json::json!({ "answer": answer })).expect("writes"),
        values,
    }
}

/// A typed attempt operation on a relayed attempt leaves as its own request,
/// in the wire form that the app reads, and its answer is read from the reply
/// that names its call.
#[tokio::test]
async fn a_typed_attempt_operation_on_a_relayed_attempt_leaves_as_its_request_and_reads_its_answer()
{
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let op = write_output();
    let call = {
        let handle = handle.clone();
        let op = op.clone();
        tokio::spawn(async move { handle.run(op).await })
    };

    let taken = tokio::time::timeout(WAIT, queued.take())
        .await
        .expect("a call frame is queued");
    let ChildFrame::AttemptCall(frame) = taken else {
        panic!("the lanes hold a call frame");
    };
    assert_eq!(
        frame.into_call(),
        perennial_core_operations::operations::wire::run::wire_call_of::<WriteOutput>(&op),
        "the call is the request of the value, written by the writer of its request"
    );
    relay.deliver(reply_to(
        AttemptCallId::new(1).unwrap(),
        answer_reply(&serde_json::json!({}), Vec::new()),
    ));
    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        Ok(())
    );
}

/// The answer of `attempt.read_published` is read with its value bytes.
#[tokio::test]
async fn a_typed_published_read_on_a_relayed_attempt_reads_the_published_value() {
    use perennial_core_operations::operations::attempts::{
        PublishedBytes, PublishedRead, PublishedValueName, ReadPublishedFromAttempt,
    };
    let (relay, _queued) = relay();
    let handle = relay.attempt_of(occupant());
    let op = ReadPublishedFromAttempt {
        run: write_output().run,
        name: PublishedValueName::new("progress".to_owned()).unwrap(),
    };
    let call = tokio::spawn(async move { handle.run(op).await });
    while relay.waiting() == 0 {
        tokio::task::yield_now().await;
    }
    relay.deliver(reply_to(
        AttemptCallId::new(1).unwrap(),
        answer_reply(
            &serde_json::json!({"kind": "published", "value": {"offset": 0, "length": 2}}),
            b"40".to_vec(),
        ),
    ));
    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        Ok(PublishedRead::Value(
            PublishedBytes::new(b"40".to_vec()).unwrap()
        ))
    );
}

/// A refusal of the parent is read back as the refusal that the parent made:
/// its class, its subject, its detail.
#[tokio::test]
async fn a_typed_attempt_operation_on_a_relayed_attempt_reads_the_refusal_of_the_parent() {
    use perennial_core_model::refusal::{
        Refusal, RefusalDetail, RefusalKind, RefusalSubject, RunId, SubjectTarget,
    };
    use perennial_core_operations::operations::CallName;
    let (relay, _queued) = relay();
    let handle = relay.attempt_of(occupant());
    let op = write_output();
    let refusal = Refusal::new(
        RefusalKind::AttemptLostClaim,
        RefusalSubject {
            call: CallName::WriteOutput,
            target: SubjectTarget::Run(RunId::Task(op.run.run)),
        },
        RefusalDetail::new("the claim moved"),
    );
    let call = tokio::spawn(async move { handle.run(op).await });
    while relay.waiting() == 0 {
        tokio::task::yield_now().await;
    }
    let record = perennial_core_operations::operations::wire::refusal_record::refusal_record(
        &refusal,
        ClientFamily::Rust,
    );
    relay.deliver(reply_to(
        AttemptCallId::new(1).unwrap(),
        WireReply::Refused {
            meta: serde_json::to_vec(&record).expect("writes"),
        },
    ));
    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        Err(refusal)
    );
}

/// An operation of `attempt.app` enters with its typed request: the request
/// leaves in the wire form that the app reads, and the typed answer is read
/// from the reply that names the call.
#[tokio::test]
async fn a_typed_app_operation_on_a_relayed_attempt_leaves_as_its_request_and_reads_its_answer() {
    use perennial_core_model::refusal::RegisteredName;
    use perennial_core_operations::operations::reads::{ExpectedDefinition, ReadTaskPublished};
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let request = ReadTaskPublished {
        run: TaskRunId::new(Uuid::from_u128(1)),
        expected: ExpectedDefinition::Any,
        value: RegisteredName::new("progress".to_owned()).unwrap(),
    };
    let call = {
        let request = request.clone();
        tokio::spawn(async move { handle.run_app::<ReadTaskPublished>(request).await })
    };
    let taken = tokio::time::timeout(WAIT, queued.take())
        .await
        .expect("a call frame is queued");
    let ChildFrame::AttemptCall(frame) = taken else {
        panic!("the lanes hold a call frame");
    };
    assert_eq!(
        frame.into_call(),
        perennial_core_operations::operations::wire::run::wire_call_of::<ReadTaskPublished>(
            &request
        ),
        "the call is the request, written by the writer of its request"
    );
    relay.deliver(reply_to(
        AttemptCallId::new(1).unwrap(),
        answer_reply(
            &serde_json::json!({"kind": "not_published_yet"}),
            Vec::new(),
        ),
    ));
    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        Ok(perennial_core_operations::operations::reads::PublishedRead::NotPublishedYet)
    );
}

/// A refusal of a class that no attempt operation of the attempt itself
/// answers (`RunNotFound`) is read back as the refusal that the parent made.
#[tokio::test]
async fn a_typed_app_operation_on_a_relayed_attempt_reads_the_refusal_of_the_parent() {
    use perennial_core_model::refusal::{
        Refusal, RefusalDetail, RefusalKind, RefusalSubject, RegisteredName, RunId, SubjectTarget,
    };
    use perennial_core_operations::operations::reads::{ExpectedDefinition, ReadTaskPublished};
    use perennial_core_operations::operations::CallName;
    let (relay, _queued) = relay();
    let handle = relay.attempt_of(occupant());
    let run = TaskRunId::new(Uuid::from_u128(1));
    let request = ReadTaskPublished {
        run,
        expected: ExpectedDefinition::Any,
        value: RegisteredName::new("progress".to_owned()).unwrap(),
    };
    let refusal = Refusal::new(
        RefusalKind::RunNotFound,
        RefusalSubject {
            call: CallName::ReadPublished,
            target: SubjectTarget::Run(RunId::Task(run)),
        },
        RefusalDetail::new("no such run"),
    );
    let call = tokio::spawn(async move { handle.run_app::<ReadTaskPublished>(request).await });
    while relay.waiting() == 0 {
        tokio::task::yield_now().await;
    }
    let record = perennial_core_operations::operations::wire::refusal_record::refusal_record(
        &refusal,
        ClientFamily::Rust,
    );
    relay.deliver(reply_to(
        AttemptCallId::new(1).unwrap(),
        WireReply::Refused {
            meta: serde_json::to_vec(&record).expect("writes"),
        },
    ));
    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        Err(refusal)
    );
}

/// A state read enters with its typed request and reads back the public state
/// that the parent wrote: the value of a direct attempt.
#[tokio::test]
async fn a_state_read_on_a_relayed_attempt_reads_the_public_state_that_the_parent_wrote() {
    use perennial_core_operations::operations::reads::{ExpectedDefinition, ReadTaskState};
    use perennial_core_operations::operations_test_support::public_state::{
        task_facts_with_every_fact, task_state_live_with_every_fact,
    };
    let (relay, mut queued) = relay();
    let handle = relay.attempt_of(occupant());
    let request = ReadTaskState {
        run: TaskRunId::new(task_facts_with_every_fact().task_run_id),
        expected: ExpectedDefinition::Any,
    };
    let state = task_state_live_with_every_fact();
    let call = {
        let request = request.clone();
        tokio::spawn(async move { handle.run_app::<ReadTaskState>(request).await })
    };
    let taken = tokio::time::timeout(WAIT, queued.take())
        .await
        .expect("a call frame is queued");
    let ChildFrame::AttemptCall(frame) = taken else {
        panic!("the lanes hold a call frame");
    };
    assert_eq!(
        frame.into_call(),
        perennial_core_operations::operations::wire::run::wire_call_of::<ReadTaskState>(&request),
    );
    let written = perennial_core_operations::operations::wire::run::encode_answer(&state);
    relay.deliver(reply_to(
        AttemptCallId::new(1).unwrap(),
        answer_reply(&written.json, written.values),
    ));
    assert_eq!(
        tokio::time::timeout(WAIT, call).await.unwrap().unwrap(),
        Ok(state)
    );
}

/// The most bytes of one call on the relay of the tests of large calls: the
/// bound of the protocol is a gigabyte.
const SMALL_CALL_BOUND: usize = 1_024;

/// The refusal that the body gets for `call`, which must not leave the child.
async fn refused_in_the_child(
    handle: &AttemptHandle,
    queued: &mut QueuedFrames,
    call: WireCall,
) -> Refusal {
    let reply = tokio::select! {
        reply = handle.run_wire(call, ClientFamily::Rust) => reply,
        frame = queued.take() => panic!("the call left the child: {frame:?}"),
    };
    let WireReply::Refused { meta } = reply else {
        panic!("the call is refused, got {reply:?}");
    };
    let record = serde_json::from_slice(&meta).expect("the record is JSON");
    read_refusal(&record).expect("the record is a refusal")
}

/// A batch whose values do not fit a frame gets the refusal of a batch that is
/// too large, as from the parent. Its place is free again for the next call.
#[tokio::test]
async fn a_batch_that_does_not_fit_a_frame_is_refused_in_the_child_as_too_large() {
    let (writer, mut queued) = FrameWriter::without_thread(64);
    let relay = ChildRelay::with_call_bound(writer, SMALL_CALL_BOUND);
    let handle = relay.attempt_of(occupant());
    let batch = WireCall {
        meta: br#"{"op":"send_task_batch","args":{}}"#.to_vec(),
        values: vec![b'1'; SMALL_CALL_BOUND],
    };
    for _ in 0..=ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT {
        let refusal = refused_in_the_child(&handle, &mut queued, batch.clone()).await;
        assert_eq!(
            refusal.kind,
            RefusalKind::Deploy(DeployCode::BatchTooLarge),
            "{refusal:?}"
        );
        assert_eq!(refusal.subject.call, CallName::SendBatch);
    }
    assert_eq!(relay.waiting(), 0);

    let next = spawn_call(&handle, "after");
    let (id, _meta) = next_call(&mut queued).await;
    relay.deliver(reply_to(id, answered("after")));
    assert_eq!(
        tokio::time::timeout(WAIT, next).await.unwrap().unwrap(),
        answered("after")
    );
}

/// A call with one value gets the refusal of the reader of its request, which
/// names the argument, as from the parent.
#[tokio::test]
async fn a_value_that_does_not_fit_a_frame_is_refused_in_the_child_with_its_argument() {
    let (writer, mut queued) = FrameWriter::without_thread(64);
    let relay = ChildRelay::with_call_bound(writer, SMALL_CALL_BOUND);
    let handle = relay.attempt_of(occupant());
    let chunk = vec![b'c'; OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM + 1];
    let meta = serde_json::json!({
        "op": "write_output",
        "args": {
            "run": {"id": Uuid::from_u128(1).to_string(), "retention_class": 1},
            "chunk": {"offset": 0, "length": chunk.len()},
        },
    });
    let call = WireCall {
        meta: meta.to_string().into_bytes(),
        values: chunk,
    };
    let refusal = refused_in_the_child(&handle, &mut queued, call).await;
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::ByteSizeOutOfRange,
            field: CallField::Chunk,
        },
        "{refusal:?}"
    );
    assert_eq!(refusal.subject.call, CallName::WriteOutput);
}
