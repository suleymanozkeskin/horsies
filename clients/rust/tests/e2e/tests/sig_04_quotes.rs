//! Scenario SIG-04: replies to signals across a worker kill, no reply, an unasked signal, a full buffer and an
//! oversized payload.

use std::time::Duration;

use perennial::{
    Client, CommandOutcome, KeyedSignalOutcome, Origin, Reason, ReasonCode, ReplyNotComingCause,
    ReplyWaitAnswer, RunEndKind, RunningSteps, SignalOutcome, Signaled, WorkflowRunEvent,
    WorkflowRunState,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_for_workers, wait_until};
use perennial_e2e::helpers::{child_run, wait_body_keys, wait_for_end};
use perennial_e2e::invariants::{self, StepAddress, body_key, completed_text, effect_set, task_id};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::mix;
use perennial_e2e::programs::quotes::{
    self as program, Label, Offer, Plan, QUOTE, Quote, STORED_VALUE_LIMIT_BYTES, SellerIn,
    SellerRef, Sold, offer_for,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const CRASH: &str = "k1";
const TWO: &str = "k22";
const UNASKED: &str = "k333";
const FULL: &str = "k4444";

async fn wait_starts(url: &str, body: &str, key: &str, count: usize, what: &str) {
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, Some(body)).await;
            (starts.iter().filter(|start| start.key == key).count() >= count).then_some(())
        },
        RECOVERY_BOUND,
        what,
    )
    .await;
}

async fn wait_reply(
    app: &Client,
    sent: &Signaled<Offer>,
    bound: Duration,
) -> ReplyWaitAnswer<Offer> {
    wait_until(
        async || match app.wait_reply(sent, Duration::from_secs(1)).await {
            Ok(ReplyWaitAnswer::StillOpen(_)) => None,
            Ok(answer) => Some(answer),
            Err(reason) => panic!("wait_reply: {reason:?}"),
        },
        bound,
        "a reply or the end of the reply",
    )
    .await
}

async fn signal_quote(app: &Client, run: &SellerRef, item: &str) -> Signaled<Offer> {
    match app
        .signal(
            run,
            QUOTE.with(Quote {
                item: item.to_owned(),
            }),
        )
        .await
    {
        SignalOutcome::Signaled(signaled) => signaled,
        other => panic!("signal Quote {item}: {other:?}"),
    }
}

fn expect_replied(answer: ReplyWaitAnswer<Offer>, item: &str) {
    match answer {
        ReplyWaitAnswer::Replied(offer) => {
            // guarantee: R14p
            assert_eq!(offer, offer_for(item))
        }
        other => panic!("expected Replied for {item}, got {other:?}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Quotes, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;

    // 1. A seller whose price step is held when the worker is killed; the reply comes from the new worker.
    let crash_seller = mix::start_run(&app, || {
        program::seller_call(
            mode,
            SellerIn {
                item: CRASH.to_owned(),
                plan: Plan::Normal,
            },
        )
    })
    .await;
    let crash_signal = signal_quote(&app, &crash_seller, CRASH).await;
    wait_starts(
        &url,
        "price",
        CRASH,
        1,
        "the price step standing at its gate",
    )
    .await;
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    wait_starts(
        &url,
        "price",
        CRASH,
        2,
        "the retried price step standing at its gate",
    )
    .await;
    ledger::open_gate(&url, &program::gate_name("price", CRASH))
        .await
        .expect("the price CRASH gate opens");
    let replied = wait_reply(&app, &crash_signal, RECOVERY_BOUND).await;
    expect_replied(replied, CRASH);

    // 2. A seller that replies to its first Quote and takes a second one without a reply.
    ledger::open_gate(&url, &program::gate_name("price", TWO))
        .await
        .expect("the price TWO gate opens");
    let two = mix::start_run(&app, || {
        program::seller_call(
            mode,
            SellerIn {
                item: TWO.to_owned(),
                plan: Plan::Normal,
            },
        )
    })
    .await;
    let one = signal_quote(&app, &two, TWO).await;
    let replied = wait_reply(&app, &one, STEP_BOUND).await;
    expect_replied(replied, TWO);
    let two_more = signal_quote(&app, &two, TWO).await;
    let no_reply = wait_reply(&app, &two_more, STEP_BOUND).await;
    match no_reply {
        ReplyWaitAnswer::ReplyNotComing(not_coming) => {
            // guarantee: P8-5
            assert_eq!(not_coming.cause, ReplyNotComingCause::ConsumedWithNoReply)
        }
        other => panic!("second Quote reply: {other:?}"),
    }

    // 3. A seller that ends before it waits: the Quote that it never takes.
    let unasked = mix::start_run(&app, || {
        program::seller_call(
            mode,
            SellerIn {
                item: UNASKED.to_owned(),
                plan: Plan::EndsUnasked,
            },
        )
    })
    .await;
    wait_body_keys(&url, "hold", &[UNASKED], 1).await;
    let pending = signal_quote(&app, &unasked, UNASKED).await;
    ledger::open_gate(&url, &program::gate_name("hold", UNASKED))
        .await
        .expect("the hold UNASKED gate opens");
    let never = wait_reply(&app, &pending, STEP_BOUND).await;
    match never {
        ReplyWaitAnswer::ReplyNotComing(not_coming) => {
            // guarantee: T03p
            assert_eq!(not_coming.cause, ReplyNotComingCause::SignalNotConsumed)
        }
        other => panic!("unasked Quote reply: {other:?}"),
    }

    // 4. A seller that does not wait yet: the buffer of two is full at the third Quote; an oversized payload is
    // refused before any write.
    let full = mix::start_run(&app, || {
        program::seller_call(
            mode,
            SellerIn {
                item: FULL.to_owned(),
                plan: Plan::Held,
            },
        )
    })
    .await;
    wait_body_keys(&url, "hold", &[FULL], 1).await;
    for _ in 0..2 {
        let _accepted = signal_quote(&app, &full, FULL).await;
    }
    let refused = app
        .signal(
            &full,
            QUOTE
                .with(Quote {
                    item: FULL.to_owned(),
                })
                .dedup_key("q3"),
        )
        .await;
    match refused {
        KeyedSignalOutcome::NotSignaled(reason) => {
            // guarantee: P8-6
            assert!(
                matches!(reason, perennial::sets::SignalReason::SignalBufferFull(_)),
                "{reason:?}"
            )
        }
        other => panic!("third Quote: {other:?}"),
    }
    let refused_again = app
        .signal(
            &full,
            QUOTE
                .with(Quote {
                    item: FULL.to_owned(),
                })
                .dedup_key("q3"),
        )
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            &refused_again,
            KeyedSignalOutcome::NotSignaled(perennial::sets::SignalReason::SignalBufferFull(_))
        ),
        "a refused signal left its dedup key: {refused_again:?}"
    );
    let oversized_item = "x".repeat(
        usize::try_from(2 * STORED_VALUE_LIMIT_BYTES).expect("the oversize length fits usize"),
    );
    let oversized = app
        .signal(
            &full,
            QUOTE
                .with(Quote {
                    item: oversized_item,
                })
                .dedup_key("big"),
        )
        .await;
    match oversized {
        KeyedSignalOutcome::NotSignaled(reason) => {
            assert!(
                matches!(reason, perennial::sets::SignalReason::DeployError(_)),
                "{reason:?}"
            );
            assert_eq!(reason.code(), ReasonCode::ValueOverRegisteredLimit);
        }
        other => panic!("oversized Quote: {other:?}"),
    }
    let events = invariants::history(&app, &full).await;
    let accepted = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
        .count();
    assert_eq!(accepted, 2, "a refused signal was written");
    let cancelled = app
        .cancel(&full, RunningSteps::StopRunningSteps, "done")
        .await;
    assert!(
        matches!(cancelled, CommandOutcome::Applied { .. }),
        "cancel full: {cancelled:?}"
    );
    let _full_end = wait_for_end(&app, &full, STEP_BOUND).await;
    ledger::open_gate(&url, &program::gate_name("hold", FULL))
        .await
        .expect("the hold FULL gate opens");

    // The crash seller takes a second Quote and ends with no reply to it; every seller that ran to its end completed.
    let second_quote = signal_quote(&app, &crash_seller, CRASH).await;
    let no_reply = wait_reply(&app, &second_quote, STEP_BOUND).await;
    assert!(
        matches!(no_reply, ReplyWaitAnswer::ReplyNotComing(_)),
        "second Quote of crash seller: {no_reply:?}"
    );
    for (run, item) in [(&crash_seller, CRASH), (&two, TWO), (&unasked, UNASKED)] {
        let end = wait_for_end(&app, run, STEP_BOUND).await;
        let expected = Sold {
            item: item.to_owned(),
        };
        match end {
            Ok(actual) => assert_eq!(actual, expected, "{item}: end"),
            Err(failure) => panic!("{item}: end {failure}"),
        }
        let state = match app.state(run).await {
            Ok(state) => state,
            Err(reason) => panic!("{item}: state {reason}"),
        };
        match state.state {
            WorkflowRunState::Ended(ended) => {
                assert_eq!(ended.end, RunEndKind::Completed, "{item}: state")
            }
            other => panic!("{item}: state {other}"),
        }
        if item != UNASKED {
            invariants::check_workflow_end(
                &app,
                run,
                RunEndKind::Completed,
                &completed_text(&expected),
            )
            .await;
        }
        invariants::check_origin(&app, run, &Origin::SentByCaller).await;
    }

    // crash_traceable: the price attempt that the kill ended was lost with the killed worker and retried once.
    let price_found = child_run(
        &app,
        &crash_seller,
        StepAddress::Number(2),
        "the price step run",
    )
    .await;
    let price_run = program::price_ref(task_id(price_found, "price"));
    let lost = invariants::check_lost_then_retried(
        &invariants::attempts(&app, &price_run).await,
        &killed_worker,
        "price",
        true,
    );
    assert_eq!(lost, 1, "price lost {lost} attempts");
    invariants::check_tokens_grow(&url, "price", &[]).await;
    let _lost_wake = invariants::check_lost_wake_ups_with(
        &app,
        &crash_seller,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("price", &[CRASH, TWO]), ("hold", &[UNASKED])]),
    )
    .await;
    let starts = [
        (body_key("price", CRASH), 2),
        (body_key("price", TWO), 1),
        (body_key("hold", UNASKED), 1),
        (body_key("hold", FULL), 1),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        SharedAsync => sig_04_replies_across_a_crash_with_no_reply_for_a_signal_nobody_takes_and_refusals_shared_async,
        Isolated => sig_04_replies_across_a_crash_with_no_reply_for_a_signal_nobody_takes_and_refusals_isolated,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sig_04_buyer_signals_its_seller_and_waits_for_the_reply_through_recorded_calls() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "sig04buy")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Quotes, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    wait_for_workers(&app, 1).await;
    ledger::open_gate(&url, "price:b1")
        .await
        .expect("the price b1 gate opens");
    let buyer = mix::start_run(&app, || {
        program::buyer_call(
            mode,
            Label {
                label: "b1".to_owned(),
            },
        )
    })
    .await;
    let end = wait_for_end(&app, &buyer, STEP_BOUND).await;
    match end {
        Ok(actual) => assert_eq!(actual, offer_for("b1"), "buyer end"),
        Err(failure) => panic!("buyer end: {failure}"),
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sig_04_history_of_a_run_that_ends_with_an_untaken_reply_signal_is_readable() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "sig04his")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Quotes, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    wait_for_workers(&app, 1).await;
    let run = mix::start_run(&app, || {
        program::seller_call(
            mode,
            SellerIn {
                item: UNASKED.to_owned(),
                plan: Plan::EndsUnasked,
            },
        )
    })
    .await;
    wait_body_keys(&url, "hold", &[UNASKED], 1).await;
    let sent = app
        .signal(
            &run,
            QUOTE.with(Quote {
                item: UNASKED.to_owned(),
            }),
        )
        .await;
    assert!(matches!(sent, SignalOutcome::Signaled(_)), "{sent:?}");
    ledger::open_gate(&url, &program::gate_name("hold", UNASKED))
        .await
        .expect("the hold UNASKED gate opens");
    let _end = wait_for_end(&app, &run, STEP_BOUND).await;
    let events = invariants::history(&app, &run).await;
    let not_consumed = events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
        .count();
    assert_eq!(not_consumed, 1);
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
