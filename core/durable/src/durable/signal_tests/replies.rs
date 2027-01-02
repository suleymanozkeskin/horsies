//! The wait for a reply wakes at the notice of the reply itself.

use crate::durable::frontier::DurableContext;
use crate::durable::waits::{SignalArrival, WaitFirstAnswer, WaitMember};
use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::durable_test_support::signals::{at, fixture, request, turn, until_hour};
use perennial_core_db::db::ConnectPurpose;
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::good_reads::GoodReads;
use perennial_core_store::broker::process_listener::ProcessListener;
use perennial_core_store::broker::wait_wakes::{NextRead, WaitPace};
use perennial_core_store::test_support::connect;
use perennial_core_store::workflow_engine::signals::replies::{
    rereads_at_notices, wait_with, ReplyRereads, ReplySource,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, ReplyWaitAnswer, SentSignalRef, SignalDedup, SignalMatchKey,
    SignalSendRequest, SignalSender,
};
use std::time::Duration;
use tokio::time::{timeout, Instant};

/// A slice that never ends within a test.
const LONG_SLICE: Duration = Duration::from_secs(3_600);

/// The bound of a step that must not wait for a slice.
const PROMPT: Duration = Duration::from_secs(20);

fn ask() -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    })
}

/// Replies to the signal and then waits for one more, so the run stays open.
async fn replies_and_stays_open(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let WaitFirstAnswer::SignalReceived { signal, .. } =
        ctx.wait_first(&[ask()], until_hour()).await?
    else {
        panic!("expected the signal")
    };
    ctx.reply(&signal, b"\"pong\"").await?;
    let _next = ctx.wait_first(&[ask()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn a_reply_wakes_the_wait_by_its_own_notice_while_the_receiver_is_open() {
    let h = fixture().await;
    let run = h.start_graph("dur.peer", 1, b"{}").await;
    let call = SignalSendRequest {
        dedup: SignalDedup::ByKey("ask-1".to_owned()),
        ..request(&h, run, "dur.peer", "ask", b"1")
    };
    let prepared = prepare_signal(call, SignalSender::Caller).expect("valid");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("sent");
    let sent = SentSignalRef {
        receiver: at(&h, run),
        dedup_digest: prepared.dedup_digest(),
    };
    let listener = ProcessListener::on_session_url(
        h.db.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let pace = WaitPace {
        first_read_at: Instant::now(),
        deadline: None,
        slice: LONG_SLICE,
    };
    let mut rereads = ReplyRereads::Listening(rereads_at_notices(&listener, sent, pace));
    for channel in ["the first channel", "the second channel"] {
        let due = timeout(PROMPT, rereads.next()).await;
        assert_eq!(due, Ok(NextRead::Due), "listening starts: {channel}");
    }

    let _suspended = turn(&h, |ctx| Box::pin(replies_and_stays_open(ctx))).await;
    // the wake-up can have sent it already: then this drain finds nothing
    connect(h.db.url())
        .await
        .batch_execute("SELECT perennial.perennial_send_owed_notices(1000)")
        .await
        .expect("send the owed notices");

    let due = timeout(PROMPT, rereads.next()).await;
    assert_eq!(due, Ok(NextRead::Due), "the notice of the reply");
    let good_reads = GoodReads::default();
    let source = ReplySource {
        pool: &h.pool,
        log: StatementLog::Off,
        codec: None,
        good_reads: &good_reads,
    };
    let answer = timeout(PROMPT, wait_with(source, sent, &mut rereads))
        .await
        .expect("the read after the notice finds the reply")
        .expect("read");
    assert_eq!(answer, ReplyWaitAnswer::Replied(b"\"pong\"".to_vec()));
}
