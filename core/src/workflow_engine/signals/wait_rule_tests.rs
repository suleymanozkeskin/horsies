//! Live PostgreSQL tests of what answers a durable wait first when signals,
//! member ends, the reply of another run and a duplicate end meet in the inbox
//! of one run, and of a signal against the time of its wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;
use uuid::Uuid;

use super::tests::{
    approval, at, count, finish_step_tasks, fixture, request, send, turn, until_hour, BodyFuture,
};
use super::{
    SentSignalRef, SignalDedup, SignalDelivery, SignalMatchKey, SignalSendAnswer, SignalSendError,
    SignalSendRequest,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::change_waiters::{SeenToken, WatchedFact, WorkflowRunFact};
use crate::workflow_engine::durable::recorded_calls::RecordedSignal;
use crate::workflow_engine::durable::waits::{
    ChangeAnswer, ChangeOfMember, SignalArrival, WaitAllAnswer, WaitFirstAnswer, WaitMember,
    WaitUntil,
};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableTaskRequest, DurableTurnOutcome,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};

/// The durable function whose waits these tests answer: it takes `approval`
/// (a buffer of two) and `ask`.
const WAITER: &str = "dur.sig";
/// The durable function that `WAITER` asks: it takes `ask` and replies.
const PEER: &str = "dur.peer";
/// The payloads of the approvals, in the order in which a test sends them.
const FIRST_APPROVAL: &[u8] = b"\"first\"";
const SECOND_APPROVAL: &[u8] = b"\"second\"";
const THIRD_APPROVAL: &[u8] = b"\"third\"";
/// The seconds that pass a wait of one hour.
const PAST_THE_HOUR_SECONDS: i64 = 3_601;

const REPLY_ITEMS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 6";
const UNCONSUMED_SIGNALS: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
     WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NULL";

/// The answer of a wait, as the code of a wake-up leaves it for the test.
type Slot<T> = Arc<Mutex<Option<T>>>;

fn keep<T>(slot: &Slot<T>, answer: T) {
    *slot.lock().expect("the slot") = Some(answer);
}

fn kept<T: Clone>(slot: &Slot<T>) -> Option<T> {
    slot.lock().expect("the slot").clone()
}

fn early_approval() -> SignalArrival {
    SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    }
}

fn ask_arrival() -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    })
}

/// A point in the code of a wake-up, after its phase 1, where the test acts
/// before the code goes on.
struct HandOff {
    reached: oneshot::Sender<()>,
    go_on: oneshot::Receiver<()>,
}

impl HandOff {
    async fn meet(self) {
        self.reached
            .send(())
            .expect("the test waits for the hand-off");
        self.go_on.await.expect("the test lets the code go on");
    }
}

/// A [`HandOff`] for the code, with the ends of the test.
fn hand_off() -> (HandOff, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (reached, reached_seen) = oneshot::channel();
    let (go_on_sent, go_on) = oneshot::channel();
    (HandOff { reached, go_on }, reached_seen, go_on_sent)
}

/// Runs the next due wake-up, whose code stops at an open wait.
async fn suspends<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let report = turn(h, body).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected an open wait, got {:?}",
        report.outcome
    );
}

async fn send_approval(
    h: &GraphTestHarness,
    run: Uuid,
    payload: &[u8],
) -> Result<SignalSendAnswer, SignalSendError> {
    send(h, request(h, run, WAITER, "approval", payload)).await
}

/// What the sender of an accepted approval was told: its delivery, and the
/// approvals that wait in the buffer.
async fn told(h: &GraphTestHarness, run: Uuid, payload: &[u8]) -> (SignalDelivery, u32) {
    let answer = send_approval(h, run, payload)
        .await
        .expect("the approval is accepted");
    let SignalSendAnswer::Accepted {
        delivery, buffered, ..
    } = answer
    else {
        panic!("expected an accepted approval, got {answer:?}");
    };
    (delivery, buffered)
}

// ---------------------------------------------------------------------------
// A wait that opens behind the reply item of an earlier ask
// ---------------------------------------------------------------------------

/// Replies to the first ask, then waits for a second one: the run stays open.
async fn replies_once(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx.wait_first(&[ask_arrival()], until_hour()).await?;
    let WaitFirstAnswer::SignalReceived { signal, .. } = answer else {
        panic!("expected an ask, got {answer:?}")
    };
    ctx.reply(&signal, b"\"pong\"").await?;
    ctx.wait_first(&[ask_arrival()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Asks `peer` once; a reply member names the signal that it gives.
async fn asks(
    ctx: &mut DurableContext,
    peer: WorkflowRunLocation,
    dedup_key: &str,
) -> Result<SentSignalRef, DurableBodyError> {
    let recorded = ctx
        .signal(SignalSendRequest {
            target: peer,
            expected: crate::workflow_engine::durable::expected_run::ExpectedWorkflowRun::named(
                PEER.to_owned(),
            ),
            signal_name: "ask".to_owned(),
            payload: b"\"ping\"".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByKey(dedup_key.to_owned()),
            request_id: mint_workflow_id().expect("a request id"),
        })
        .await?;
    match recorded {
        RecordedSignal::Accepted { sent, .. } => Ok(sent),
        RecordedSignal::Refused(refusal) => panic!("the peer refused the ask: {refusal:?}"),
    }
}

/// Asks `peer` and reads its reply at the call of the wait. The peer replies
/// at `peer_replies`, after phase 1 of this wake-up, so no wake-up has consumed
/// the inbox item of the reply when the code goes on.
async fn reads_a_reply_at_the_call(
    ctx: &mut DurableContext,
    peer: WorkflowRunLocation,
    peer_replies: HandOff,
) -> Result<(), DurableBodyError> {
    let sent = asks(ctx, peer, "ask-1").await?;
    peer_replies.meet().await;
    let answer = ctx
        .wait_first(
            &[WaitMember::Change(ChangeOfMember::Reply(sent))],
            until_hour(),
        )
        .await?;
    assert!(
        matches!(
            answer,
            WaitFirstAnswer::Changed {
                answer: ChangeAnswer::Replied { .. },
                ..
            }
        ),
        "the reply is there at the call: {answer:?}"
    );
    Ok(())
}

/// A run of [`WAITER`] that holds the buffered [`FIRST_APPROVAL`], and its
/// peer: a run of [`PEER`] that waits for an ask.
async fn run_with_a_buffered_approval_and_its_peer(
    h: &GraphTestHarness,
) -> (Uuid, WorkflowRunLocation) {
    let peer = h.start_graph(PEER, 1, b"{}").await;
    suspends(h, |ctx| Box::pin(replies_once(ctx))).await;
    let run = h.start_graph(WAITER, 1, b"{}").await;
    assert_eq!(
        told(h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1)
    );
    (run, at(h, peer))
}

/// Runs the next wake-up of `run` with `body`; the peer replies at its hand-off.
async fn turn_with_a_reply_inside<F>(h: &GraphTestHarness, run: Uuid, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext, HandOff) -> BodyFuture<'a> + Send,
{
    let (peer_replies, reached, go_on) = hand_off();
    let reply = async {
        reached.await.expect("the code reaches the hand-off");
        suspends(h, |ctx| Box::pin(replies_once(ctx))).await;
        assert_eq!(
            count(h, REPLY_ITEMS, run).await,
            1,
            "the reply item waits in the inbox of the run"
        );
        go_on.send(()).expect("the code waits at the hand-off");
    };
    let (_report, ()) = tokio::join!(
        Box::pin(turn(h, move |ctx| body(ctx, peer_replies))),
        Box::pin(reply)
    );
}

#[tokio::test]
async fn a_buffered_signal_answers_a_wait_for_first_that_opens_behind_an_old_reply_item() {
    let h = fixture().await;
    let (run, peer) = run_with_a_buffered_approval_and_its_peer(&h).await;
    let answer: Slot<WaitFirstAnswer> = Arc::default();
    let slot = Arc::clone(&answer);
    turn_with_a_reply_inside(&h, run, move |ctx, peer_replies| {
        Box::pin(async move {
            reads_a_reply_at_the_call(ctx, peer, peer_replies).await?;
            let sent = asks(ctx, peer, "ask-2").await?;
            let members = [WaitMember::Change(ChangeOfMember::Reply(sent)), approval()];
            keep(&slot, ctx.wait_first(&members, until_hour()).await?);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let answer = kept(&answer);
    assert!(
        matches!(
            &answer,
            Some(WaitFirstAnswer::SignalReceived { member: 1, signal })
                if signal.payload == FIRST_APPROVAL
        ),
        "the wait takes the buffered approval at its call: {answer:?}"
    );
}

#[tokio::test]
async fn a_buffered_signal_answers_a_wait_for_all_that_opens_behind_an_old_reply_item() {
    let h = fixture().await;
    let (run, peer) = run_with_a_buffered_approval_and_its_peer(&h).await;
    let answer: Slot<WaitAllAnswer> = Arc::default();
    let slot = Arc::clone(&answer);
    turn_with_a_reply_inside(&h, run, move |ctx, peer_replies| {
        Box::pin(async move {
            reads_a_reply_at_the_call(ctx, peer, peer_replies).await?;
            let end_of_peer = WaitMember::Change(ChangeOfMember::Observe {
                watched: WatchedFact::WorkflowRun {
                    run: peer,
                    fact: WorkflowRunFact::End,
                },
                after: SeenToken::NotSeenYet,
            });
            let waited = ctx
                .wait_all(&[end_of_peer], &[early_approval()], until_hour())
                .await?;
            keep(&slot, waited);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    let answer = kept(&answer);
    assert!(
        matches!(
            &answer,
            Some(WaitAllAnswer::EarlySignal { member: 0, signal })
                if signal.payload == FIRST_APPROVAL
        ),
        "the wait takes the buffered approval at its call: {answer:?}"
    );
}

// ---------------------------------------------------------------------------
// A wait that opens behind a second end item of a step that ended before
// ---------------------------------------------------------------------------

/// The task of the first step, and of the step that stays open.
const FIRST_TASK: &str = "t.a";
const OPEN_TASK: &str = "t.b";
/// The step number of the first call of the code.
const FIRST_STEP: i32 = 1;

/// Waits for its first step, then for both of its steps or an early approval.
/// The test acts between the two waits at `between`, when it gives one.
async fn waits_for_one_step_then_for_both(
    ctx: &mut DurableContext,
    between: Option<HandOff>,
    both: Slot<WaitAllAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let first = ctx
        .start_task(DurableTaskRequest::new(FIRST_TASK, b"1".to_vec()))
        .await?;
    let open = ctx
        .start_task(DurableTaskRequest::new(OPEN_TASK, b"2".to_vec()))
        .await?;
    ctx.wait_first(&[WaitMember::Step(first)], WaitUntil::NoTimeBound)
        .await?;
    if let Some(between) = between {
        between.meet().await;
    }
    let members = [WaitMember::Step(first), WaitMember::Step(open)];
    let waited = ctx
        .wait_all(&members, &[early_approval()], until_hour())
        .await?;
    keep(&both, waited);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Runs both step tasks and ends the one of [`FIRST_TASK`].
async fn first_step_ends(h: &GraphTestHarness) {
    let mut running = Vec::new();
    for _step in 0..2 {
        running.push(
            h.claim_and_begin_one_task()
                .await
                .expect("a step task is due"),
        );
    }
    let first = running
        .iter()
        .find(|attempt| attempt.claimed.task_name == FIRST_TASK)
        .expect("the first step runs");
    h.finish_running_attempt(first, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
}

/// Writes the inbox item of the first step's end a second time.
async fn first_step_end_arrives_again(h: &GraphTestHarness, run: Uuid) {
    let client = crate::test_support::connect(h.db.url()).await;
    let written = client
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_inbox ( \
                 workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
                 kind, outcome_kind, command, fact_kind, ending_task_policy \
             ) VALUES ( \
                 $1, nextval('perennial.perennial_workflow_run_inbox_seq'), NULL, NULL, $2, \
                 1::smallint, 1::smallint, NULL, NULL, NULL \
             )",
            &[&run, &FIRST_STEP],
        )
        .await
        .expect("write the second end item");
    assert_eq!(written, 1);
}

/// A run with the buffered [`FIRST_APPROVAL`] whose wait for both steps opened
/// behind the second end item of the first step. That step ended before the
/// wait opened, so the item answers no member of the wait.
async fn run_behind_a_duplicate_end(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, |ctx| {
        Box::pin(waits_for_one_step_then_for_both(ctx, None, Arc::default()))
    })
    .await;
    first_step_ends(h).await;
    assert_eq!(
        told(h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1)
    );
    let (between, reached, go_on) = hand_off();
    let duplicate = async {
        reached.await.expect("the code reaches the hand-off");
        first_step_end_arrives_again(h, run).await;
        go_on.send(()).expect("the code waits at the hand-off");
    };
    let opens_the_wait = suspends(h, move |ctx| {
        Box::pin(waits_for_one_step_then_for_both(
            ctx,
            Some(between),
            Arc::default(),
        ))
    });
    let ((), ()) = tokio::join!(Box::pin(opens_the_wait), Box::pin(duplicate));
    run
}

/// The answer of the wait for both steps in the next wake-up.
async fn next_answer_of_both(h: &GraphTestHarness) -> Option<WaitAllAnswer> {
    let both: Slot<WaitAllAnswer> = Arc::default();
    let slot = Arc::clone(&both);
    let _report = turn(h, move |ctx| {
        Box::pin(waits_for_one_step_then_for_both(ctx, None, slot))
    })
    .await;
    kept(&both)
}

#[tokio::test]
async fn phase_one_gives_a_wait_its_buffered_signal_when_a_duplicate_end_answers_nothing() {
    let h = fixture().await;
    let _run = run_behind_a_duplicate_end(&h).await;
    let answer = next_answer_of_both(&h).await;
    assert!(
        matches!(
            &answer,
            Some(WaitAllAnswer::EarlySignal { member: 0, signal })
                if signal.payload == FIRST_APPROVAL
        ),
        "the wait takes the buffered approval: {answer:?}"
    );
}

#[tokio::test]
async fn phase_one_gives_a_wait_the_older_of_two_signals_when_only_the_younger_has_an_item() {
    let h = fixture().await;
    let run = run_behind_a_duplicate_end(&h).await;
    assert_eq!(
        told(&h, run, SECOND_APPROVAL).await,
        (SignalDelivery::Buffered, 2)
    );
    let answer = next_answer_of_both(&h).await;
    assert!(
        matches!(
            &answer,
            Some(WaitAllAnswer::EarlySignal { member: 0, signal })
                if signal.payload == FIRST_APPROVAL
        ),
        "the approvals are taken in the order in which they arrived: {answer:?}"
    );
}

// ---------------------------------------------------------------------------
// The members of a wait for all against its early signal
// ---------------------------------------------------------------------------

/// Starts one step and waits for `members` members that all name it, or an
/// early approval; then waits for an approval.
async fn waits_for_its_step_then_for_an_approval(
    ctx: &mut DurableContext,
    members: usize,
    all: Slot<WaitAllAnswer>,
    next: Slot<WaitFirstAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
        .await?;
    let members = vec![WaitMember::Step(step); members];
    let waited = ctx
        .wait_all(&members, &[early_approval()], until_hour())
        .await?;
    keep(&all, waited);
    keep(&next, ctx.wait_first(&[approval()], until_hour()).await?);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Starts a run of [`WAITER`] with an open wait for all on one step.
async fn run_that_waits_for_its_step(h: &GraphTestHarness, members: usize) -> Uuid {
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, move |ctx| {
        Box::pin(waits_for_its_step_then_for_an_approval(
            ctx,
            members,
            Arc::default(),
            Arc::default(),
        ))
    })
    .await;
    run
}

/// The answer of the wait for all in the next wake-up, and of the wait after it.
async fn next_answers(
    h: &GraphTestHarness,
    members: usize,
) -> (Option<WaitAllAnswer>, Option<WaitFirstAnswer>) {
    let all: Slot<WaitAllAnswer> = Arc::default();
    let next: Slot<WaitFirstAnswer> = Arc::default();
    let (all_slot, next_slot) = (Arc::clone(&all), Arc::clone(&next));
    let _report = turn(h, move |ctx| {
        Box::pin(waits_for_its_step_then_for_an_approval(
            ctx, members, all_slot, next_slot,
        ))
    })
    .await;
    (kept(&all), kept(&next))
}

#[tokio::test]
async fn a_wait_for_all_ends_by_a_last_member_that_ended_before_the_early_signal_arrived() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step(&h, 1).await;
    finish_step_tasks(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1),
        "the last member ended first"
    );
    let (all, next) = next_answers(&h, 1).await;
    assert!(
        matches!(all, Some(WaitAllAnswer::AllEnded { .. })),
        "the last member answers the wait: {all:?}"
    );
    assert!(
        matches!(
            &next,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == FIRST_APPROVAL
        ),
        "the next wait takes the approval: {next:?}"
    );
}

#[tokio::test]
async fn an_early_signal_that_was_answered_delivered_answers_a_wait_for_all_before_a_later_end() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Delivered, 0)
    );
    finish_step_tasks(&h, 1).await;
    let (all, _next) = next_answers(&h, 1).await;
    assert!(
        matches!(
            &all,
            Some(WaitAllAnswer::EarlySignal { member: 0, signal })
                if signal.payload == FIRST_APPROVAL
        ),
        "the signal came first: {all:?}"
    );
}

#[tokio::test]
async fn the_end_of_a_step_that_a_wait_for_all_names_twice_ends_both_members() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step(&h, 2).await;
    finish_step_tasks(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1),
        "one end answers both members"
    );
    let (all, _next) = next_answers(&h, 2).await;
    assert!(
        matches!(&all, Some(WaitAllAnswer::AllEnded { members }) if members.len() == 2),
        "both members answer the wait: {all:?}"
    );
}

// ---------------------------------------------------------------------------
// The member of a wait for first against its signal
// ---------------------------------------------------------------------------

/// Starts one step and waits for it or an approval; then waits for an approval.
async fn waits_for_its_step_or_an_approval(
    ctx: &mut DurableContext,
    first: Slot<WaitFirstAnswer>,
    next: Slot<WaitFirstAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
        .await?;
    let waited = ctx
        .wait_first(&[WaitMember::Step(step), approval()], until_hour())
        .await?;
    keep(&first, waited);
    keep(&next, ctx.wait_first(&[approval()], until_hour()).await?);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Starts a run of [`WAITER`] with an open wait for its step or an approval.
async fn run_that_waits_for_its_step_or_an_approval(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, |ctx| {
        Box::pin(waits_for_its_step_or_an_approval(
            ctx,
            Arc::default(),
            Arc::default(),
        ))
    })
    .await;
    run
}

/// The answer of the wait for first in the next wake-up, and of the wait after it.
async fn next_first_answers(
    h: &GraphTestHarness,
) -> (Option<WaitFirstAnswer>, Option<WaitFirstAnswer>) {
    let first: Slot<WaitFirstAnswer> = Arc::default();
    let next: Slot<WaitFirstAnswer> = Arc::default();
    let (first_slot, next_slot) = (Arc::clone(&first), Arc::clone(&next));
    let _report = turn(h, move |ctx| {
        Box::pin(waits_for_its_step_or_an_approval(
            ctx, first_slot, next_slot,
        ))
    })
    .await;
    (kept(&first), kept(&next))
}

#[tokio::test]
async fn a_wait_for_first_ends_by_a_member_that_ended_before_the_signal_arrived() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step_or_an_approval(&h).await;
    finish_step_tasks(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1),
        "the member ended first"
    );
    let (first, next) = next_first_answers(&h).await;
    assert!(
        matches!(first, Some(WaitFirstAnswer::StepEnded { member: 0, .. })),
        "the member answers the wait: {first:?}"
    );
    assert!(
        matches!(
            &next,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == FIRST_APPROVAL
        ),
        "the next wait takes the approval: {next:?}"
    );
}

#[tokio::test]
async fn a_delivered_signal_takes_no_place_in_the_buffer_when_a_member_ends_after_it() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step_or_an_approval(&h).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Delivered, 0)
    );
    finish_step_tasks(&h, 1).await;
    let second = send_approval(&h, run, SECOND_APPROVAL).await;
    let third = send_approval(&h, run, THIRD_APPROVAL).await;
    assert!(
        matches!(
            &third,
            Ok(SignalSendAnswer::Accepted {
                delivery: SignalDelivery::Buffered,
                buffered: 2,
                ..
            })
        ),
        "two approvals fit the buffer of two: {third:?}, after {second:?}"
    );
    let (first, next) = next_first_answers(&h).await;
    assert!(
        matches!(
            &first,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == FIRST_APPROVAL
        ),
        "the wait takes the delivered approval: {first:?}"
    );
    assert!(
        matches!(
            &next,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == SECOND_APPROVAL
        ),
        "the next wait takes the older of the buffered approvals: {next:?}"
    );
    assert_eq!(count(&h, UNCONSUMED_SIGNALS, run).await, 1);
}

// ---------------------------------------------------------------------------
// A signal against the time of its wait
// ---------------------------------------------------------------------------

/// Waits for an approval for an hour, twice.
async fn waits_twice_for_an_approval(
    ctx: &mut DurableContext,
    answers: Arc<Mutex<Vec<WaitFirstAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    for _wait in 0..2 {
        let answer = ctx.wait_first(&[approval()], until_hour()).await?;
        answers.lock().expect("the answers").push(answer);
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// A run under the test clock with an open wait of one hour for an approval.
async fn run_that_waits_an_hour(h: &GraphTestHarness) -> Uuid {
    h.install_test_clock().await;
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, |ctx| {
        Box::pin(waits_twice_for_an_approval(ctx, Arc::default()))
    })
    .await;
    run
}

/// The answers of both waits in the next wake-up.
async fn next_answers_of_both_waits(h: &GraphTestHarness) -> Vec<WaitFirstAnswer> {
    let answers: Arc<Mutex<Vec<WaitFirstAnswer>>> = Arc::default();
    let slot = Arc::clone(&answers);
    let _report = turn(h, move |ctx| {
        Box::pin(waits_twice_for_an_approval(ctx, slot))
    })
    .await;
    let seen = answers.lock().expect("the answers").clone();
    seen
}

#[tokio::test]
async fn a_signal_that_arrived_before_the_time_of_its_wait_answers_it_after_that_time() {
    let h = fixture().await;
    let run = run_that_waits_an_hour(&h).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Delivered, 0)
    );
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    let answers = next_answers_of_both_waits(&h).await;
    assert!(
        matches!(
            answers.as_slice(),
            [WaitFirstAnswer::SignalReceived { signal, .. }]
                if signal.payload == FIRST_APPROVAL
        ),
        "the signal arrived in time: {answers:?}"
    );
}

#[tokio::test]
async fn a_signal_that_arrives_after_the_time_of_its_wait_stays_buffered_for_the_next_wait() {
    let h = fixture().await;
    let run = run_that_waits_an_hour(&h).await;
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1)
    );
    let answers = next_answers_of_both_waits(&h).await;
    assert!(
        matches!(
            answers.as_slice(),
            [
                WaitFirstAnswer::TimeReached { .. },
                WaitFirstAnswer::SignalReceived { signal, .. }
            ] if signal.payload == FIRST_APPROVAL
        ),
        "the time answers its wait and the next wait takes the signal: {answers:?}"
    );
}
