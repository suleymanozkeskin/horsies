//! The tests of `workflow_engine::signals::wait_rule_tests` that use the layer core.

use perennial_core_durable::durable::frontier::{DurableContext, DurableTaskRequest};
use perennial_core_durable::durable::recorded_calls::RecordedSignal;
use perennial_core_durable::durable::waits::{
    ChangeAnswer, ChangeOfMember, SignalArrival, WaitAllAnswer, WaitFirstAnswer, WaitMember,
    WaitUntil,
};
use perennial_core_durable::durable::{DurableBodyError, DurableBodyResult};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome,
};
use perennial_core_durable::durable_test_support::signals::{
    approval, at, count, fixture, turn, until_hour, BodyFuture,
};
use perennial_core_durable::durable_test_support::signals_wait_rule::{
    early_approval, suspends, told, FIRST_APPROVAL, WAITER,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::change_waiters::{
    SeenToken, WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::signals::{
    SentSignalRef, SignalDedup, SignalDelivery, SignalMatchKey, SignalSendRequest,
};
use perennial_core_worker::worker_test_support::signals_wait_rule::{
    keep, kept, Slot, SECOND_APPROVAL,
};
use std::sync::Arc;
use tokio::sync::oneshot;
use uuid::Uuid;

/// The durable function that `WAITER` asks: it takes `ask` and replies.
const PEER: &str = "dur.peer";

const REPLY_ITEMS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 6";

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
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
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
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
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
