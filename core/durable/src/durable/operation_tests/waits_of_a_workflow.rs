//! The waits of a workflow run on a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::workflow_world::{
    completes, durable_turn, durable_turn_with_codec, name_of, named, publishes_one,
    publishes_one_and_completes, publishes_two, raises, run_id, send_owed_notices, world, yields,
};
use perennial_core_db::db_test_support::listening::until_the_wait_listens;
use perennial_core_model::catalog::{
    InvalidCallCode, RunEndKind, WorkflowRunState, WorkflowRunStateCode,
};
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::{CallField, DefectCause, NameKind, RefusalKind, WorkflowRunId};
use perennial_core_operations::operations::reads::answers::{
    ReplyAnswer, StateChangeAnswer, WorkflowPublishedWaitAnswer, WorkflowWaitAnswer,
};
use perennial_core_operations::operations::reads::context::ReadContext;
use perennial_core_operations::operations::reads::reply::WaitReply;
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::tests::support::{
    connect_app, defect_of_panic_payload, refusal_of, run, ErasableCodec, LONG_WAIT, NO_RUN,
};
use perennial_core_operations::operations::reads::workflow_wait::state_answer;
use perennial_core_operations::operations::reads::workflow_wait::{
    WaitChange, WaitChangeAfter, WaitWorkflowPublished, WaitWorkflowPublishedAfter, WaitWorkflowRun,
};
use perennial_core_operations::operations::wire::families::reads::MaxWait;
use perennial_core_operations::operations::CallName;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::broker::workflow_waits::{ChangeAfter, ChangeWaitOutcome};
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, ReplyNotComingCause, SentSignalRef, SignalDedup, SignalMatchKey,
    SignalSendRequest, SignalSender,
};

/// The time inside which a notice must answer a wait: far under the 1 s slice
/// of the broker wait.
const NOTICE_ANSWER_BOUND: Duration = Duration::from_millis(850);

fn invalid(code: InvalidCallCode, field: CallField) -> RefusalKind {
    RefusalKind::InvalidCall { code, field }
}

fn wait_for_end(id: WorkflowRunId, max_wait: Duration) -> WaitWorkflowRun {
    WaitWorkflowRun {
        run: id,
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        max_wait: MaxWait(max_wait),
    }
}

fn wait_state(id: WorkflowRunId, max_wait: Duration) -> WaitChange {
    WaitChange {
        run: id,
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        max_wait: MaxWait(max_wait),
    }
}

fn wait_state_after(id: WorkflowRunId, after: ChangeToken, max_wait: Duration) -> WaitChangeAfter {
    WaitChangeAfter {
        run: id,
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        after,
        max_wait: MaxWait(max_wait),
    }
}

fn wait_status(id: WorkflowRunId, max_wait: Duration) -> WaitWorkflowPublished {
    WaitWorkflowPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        value: name_of("status"),
        max_wait: MaxWait(max_wait),
    }
}

fn wait_status_after(
    id: WorkflowRunId,
    after: ChangeToken,
    max_wait: Duration,
) -> WaitWorkflowPublishedAfter {
    WaitWorkflowPublishedAfter {
        run: id,
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        value: name_of("status"),
        after,
        max_wait: MaxWait(max_wait),
    }
}

#[tokio::test]
async fn a_wait_for_the_end_wakes_at_the_run_done_notice_before_its_repoll_slice() {
    let (h, on) = world().await;
    let on = Arc::new(on);
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            (
                run(&on, wait_for_end(run_id(id), LONG_WAIT)).await,
                Instant::now(),
            )
        })
    };
    until_the_wait_listens(h.db.url()).await;
    assert!(!waiting.is_finished(), "the run is open: the wait waits");
    durable_turn(&h, completes).await;
    send_owed_notices(&h).await;
    let noticed = Instant::now();
    let (answer, finished) = waiting.await.expect("the wait task");
    let after_notice = finished.saturating_duration_since(noticed);
    assert!(
        after_notice < NOTICE_ANSWER_BOUND,
        "answered {after_notice:?} after the notice"
    );
    match answer.expect("the wait") {
        WorkflowWaitAnswer::Ended(detail) => {
            assert_eq!(detail.run.state, WorkflowRunState::Completed);
        }
        WorkflowWaitAnswer::TimedOut { .. } => panic!("the run ended"),
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_wait_for_the_end_times_out_in_the_open_state_and_reads_zero_once_and_refuses_an_unknown_run(
) {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    assert_eq!(
        run(&on, wait_for_end(run_id(id), Duration::from_millis(300)))
            .await
            .expect("the wait"),
        WorkflowWaitAnswer::TimedOut {
            state: WorkflowRunStateCode::Active
        }
    );
    assert_eq!(
        run(&on, wait_for_end(run_id(id), Duration::ZERO))
            .await
            .expect("a wait of zero reads once"),
        WorkflowWaitAnswer::TimedOut {
            state: WorkflowRunStateCode::Active
        }
    );
    assert_eq!(
        refusal_of(&on, wait_for_end(run_id(NO_RUN), LONG_WAIT)).await,
        RefusalKind::RunNotFound
    );
    let wrong = WaitWorkflowRun {
        run: run_id(id),
        expected: named("wf.main"),
        form: ExpectedForm::Any,
        max_wait: MaxWait(LONG_WAIT),
    };
    assert!(matches!(
        refusal_of(&on, wrong).await,
        RefusalKind::RunOfAnotherDefinition { found } if found.kind == NameKind::Workflow
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_wait_for_the_end_of_a_run_whose_result_key_is_erased_is_value_erased() {
    let (h, _plain) = world().await;
    let codec = ErasableCodec::new();
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn_with_codec(&h, Arc::clone(&codec) as Arc<dyn ValueCodec>, completes).await;
    let on = connect_app(h.db.url(), Arc::clone(&codec) as Arc<dyn ValueCodec>).await;
    let wait = || wait_for_end(run_id(id), LONG_WAIT);
    assert!(matches!(
        run(&on, wait()).await.expect("the wait"),
        WorkflowWaitAnswer::Ended(_)
    ));
    codec.erase();
    assert_eq!(refusal_of(&on, wait()).await, RefusalKind::ValueErased);
    h.teardown().await;
}

#[tokio::test]
async fn a_wait_ends_with_the_defect_client_closed_during_call_when_the_client_closes() {
    let (h, on) = world().await;
    let on = Arc::new(on);
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move { run(&on, wait_for_end(run_id(id), LONG_WAIT)).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    on.calls().cancel();
    let defect = defect_of_panic_payload(
        waiting
            .await
            .expect_err("the wait ends with a defect")
            .into_panic(),
    );
    assert_eq!(defect.cause, DefectCause::ClientClosedDuringCall);
    h.teardown().await;
}

#[tokio::test]
async fn a_state_wait_with_no_token_answers_at_once_with_the_state_and_its_token() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    match run(&on, wait_state(run_id(id), LONG_WAIT))
        .await
        .expect("the wait")
    {
        StateChangeAnswer::Changed(seen) => {
            assert_eq!(seen.value.run.state, WorkflowRunState::Active);
            assert_eq!(seen.token, ChangeToken::of_state_change_seq(id, 1));
            assert_eq!(seen.skipped, 0);
        }
        StateChangeAnswer::TimedOut { .. } => panic!("a wait with no token answers at once"),
    }
    match run(&on, wait_state(run_id(id), Duration::ZERO))
        .await
        .expect("a wait of zero with no token answers at once")
    {
        StateChangeAnswer::Changed(seen) => {
            assert_eq!(seen.value.run.state, WorkflowRunState::Active);
        }
        StateChangeAnswer::TimedOut { .. } => panic!("a wait with no token answers at once"),
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_state_wait_after_a_token_wakes_at_the_run_change_notice_before_its_repoll_slice() {
    let (h, on) = world().await;
    let on = Arc::new(on);
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    let token = ChangeToken::of_state_change_seq(id, 1);
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            let started = Instant::now();
            let wait = wait_state_after(run_id(id), token, LONG_WAIT);
            (run(&on, wait).await, started.elapsed())
        })
    };
    until_the_wait_listens(h.db.url()).await;
    assert!(!waiting.is_finished(), "no change yet: the wait waits");
    h.command_applies(id, WorkflowRunCommandAction::Pause).await;
    send_owed_notices(&h).await;
    let (answer, elapsed) = waiting.await.expect("the wait task");
    assert!(elapsed < NOTICE_ANSWER_BOUND, "answered after {elapsed:?}");
    match answer.expect("the wait") {
        StateChangeAnswer::Changed(seen) => {
            assert_eq!(seen.value.run.state, WorkflowRunState::Paused);
            assert_eq!(seen.token, ChangeToken::of_state_change_seq(id, 2));
        }
        StateChangeAnswer::TimedOut { .. } => panic!("the state changed"),
    }
    h.teardown().await;
}

/// The wait wakes at one state change, and the run changes again before the
/// answer reads it. The answer is the newer state, with the token of that
/// state and the change that it skipped; a wait after that token does not
/// give the same state again.
#[tokio::test]
async fn an_answer_that_reads_a_newer_state_than_its_wake_holds_the_token_of_the_newer_state() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    h.command_applies(id, WorkflowRunCommandAction::Pause).await;
    let woken_at_the_pause = ChangeWaitOutcome::StateChanged {
        state: WorkflowRunState::Paused,
        token: ChangeToken::of_state_change_seq(id, 2),
        skipped: 0,
    };
    h.command_applies(id, WorkflowRunCommandAction::Resume)
        .await;

    let call = CallName::WaitChange;
    let ctx = ReadContext::open(&on, call).expect("an open client");
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(id, 1));
    let answer = state_answer(&on, &ctx, call, (run_id(id), after), woken_at_the_pause).await;
    let StateChangeAnswer::Changed(seen) = answer.expect("the answer of the wait") else {
        panic!("the state changed");
    };
    assert_eq!(seen.value.run.state, WorkflowRunState::Active);
    assert_eq!(
        (seen.token, seen.skipped),
        (ChangeToken::of_state_change_seq(id, 3), 1),
        "the token of the resumed state, past the pause"
    );
    let next = wait_state_after(run_id(id), seen.token, Duration::from_millis(300));
    assert_eq!(
        run(&on, next).await.expect("the next wait"),
        StateChangeAnswer::TimedOut {
            state: WorkflowRunStateCode::Active
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_state_wait_after_a_token_times_out_in_the_state_it_saw() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, raises).await;
    let seq: i32 = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT state_change_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&id],
        )
        .await
        .expect("the counter")
        .get(0);
    let wait = wait_state_after(
        run_id(id),
        ChangeToken::of_state_change_seq(id, seq),
        Duration::from_millis(300),
    );
    assert_eq!(
        run(&on, wait).await.expect("the wait"),
        StateChangeAnswer::TimedOut {
            state: WorkflowRunStateCode::Quarantined
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_state_wait_refuses_a_token_of_another_run_and_a_token_of_a_published_value() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let other = h.start_graph("dur.w", 1, b"{}").await;
    let short = Duration::from_millis(300);
    assert_eq!(
        refusal_of(
            &on,
            wait_state_after(
                run_id(id),
                ChangeToken::of_state_change_seq(other, 1),
                short
            )
        )
        .await,
        RefusalKind::TokenOfAnotherRun
    );
    assert_eq!(
        refusal_of(
            &on,
            wait_state_after(run_id(id), ChangeToken::of_published(id, 1, 1), short)
        )
        .await,
        invalid(InvalidCallCode::TextOfAnotherKind, CallField::After)
    );
    assert_eq!(
        refusal_of(
            &on,
            wait_state_after(
                run_id(NO_RUN),
                ChangeToken::of_state_change_seq(NO_RUN, 1),
                short
            )
        )
        .await,
        RefusalKind::RunNotFound
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_wait_wakes_at_the_run_change_notice_and_a_second_wait_passes_the_token() {
    let (h, on) = world().await;
    let on = Arc::new(on);
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            let wait = wait_status(run_id(id), LONG_WAIT);
            (run(&on, wait).await, Instant::now())
        })
    };
    until_the_wait_listens(h.db.url()).await;
    assert!(
        !waiting.is_finished(),
        "nothing is published: the wait waits"
    );
    durable_turn(&h, publishes_one).await;
    send_owed_notices(&h).await;
    let noticed = Instant::now();
    let (answer, finished) = waiting.await.expect("the wait task");
    let after_notice = finished.saturating_duration_since(noticed);
    assert!(
        after_notice < NOTICE_ANSWER_BOUND,
        "answered {after_notice:?} after the notice"
    );
    let WorkflowPublishedWaitAnswer::Published(seen) = answer.expect("the wait") else {
        panic!("a value was published");
    };
    assert_eq!(seen.value.as_bytes(), b"\"one\"");
    durable_turn(&h, publishes_two).await;
    let second = wait_status_after(run_id(id), seen.token, LONG_WAIT);
    let WorkflowPublishedWaitAnswer::Published(next) =
        run(&on, second).await.expect("the second wait")
    else {
        panic!("a second value was published");
    };
    assert_eq!(next.value.as_bytes(), b"\"two\"");
    assert_eq!(next.skipped, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_published_wait_times_out_in_the_state_of_the_run() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let wait = wait_status(run_id(id), Duration::from_millis(300));
    assert_eq!(
        run(&on, wait).await.expect("the wait"),
        WorkflowPublishedWaitAnswer::TimedOut {
            state: WorkflowRunStateCode::Active
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_wait_of_an_ended_run_gives_the_unseen_value_first_and_then_that_none_can_come()
{
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, publishes_one).await;
    durable_turn(&h, publishes_one_and_completes).await;
    let WorkflowPublishedWaitAnswer::Published(seen) = run(&on, wait_status(run_id(id), LONG_WAIT))
        .await
        .expect("the wait")
    else {
        panic!("the value of before the end comes first");
    };
    assert_eq!(seen.value.as_bytes(), b"\"one\"");
    let asked = Instant::now();
    assert_eq!(
        run(&on, wait_status_after(run_id(id), seen.token, LONG_WAIT))
            .await
            .expect("the wait after the token"),
        WorkflowPublishedWaitAnswer::NoMoreValues {
            end: RunEndKind::Completed
        }
    );
    assert!(asked.elapsed() < NOTICE_ANSWER_BOUND, "at once");
    h.teardown().await;
}

#[tokio::test]
async fn a_published_wait_refuses_a_name_not_declared_reads_a_zero_wait_once_and_refuses_each_wrong_token(
) {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let other = h.start_graph("dur.w", 1, b"{}").await;
    let status_id: i32 = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT value_name_id FROM perennial.perennial_value_names WHERE owner_kind = 2 AND name = 'status'",
            &[],
        )
        .await
        .expect("the value name id")
        .get(0);
    let short = Duration::from_millis(300);
    let undeclared = WaitWorkflowPublished {
        value: name_of("nothing"),
        ..wait_status(run_id(id), short)
    };
    assert_eq!(
        refusal_of(&on, undeclared).await,
        invalid(
            InvalidCallCode::PublishedValueNotDeclared,
            CallField::Published
        )
    );
    let zero = wait_status(run_id(id), Duration::ZERO);
    assert!(
        run(&on, zero).await.is_ok(),
        "a wait of zero on a declared value reads once"
    );
    let with = |token: ChangeToken| wait_status_after(run_id(id), token, short);
    assert_eq!(
        refusal_of(&on, with(ChangeToken::of_published(other, status_id, 1))).await,
        RefusalKind::TokenOfAnotherRun
    );
    assert_eq!(
        refusal_of(&on, with(ChangeToken::of_state_change_seq(id, 1))).await,
        invalid(InvalidCallCode::TextOfAnotherKind, CallField::After)
    );
    assert_eq!(
        refusal_of(&on, with(ChangeToken::of_published(id, status_id + 1, 1))).await,
        invalid(InvalidCallCode::TextOfAnotherDefinition, CallField::After)
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_wait_of_a_value_whose_key_is_erased_is_value_erased() {
    let (h, _plain) = world().await;
    let codec = ErasableCodec::new();
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn_with_codec(&h, Arc::clone(&codec) as Arc<dyn ValueCodec>, publishes_one).await;
    let on = connect_app(h.db.url(), Arc::clone(&codec) as Arc<dyn ValueCodec>).await;
    codec.erase();
    let wait = wait_status(run_id(id), LONG_WAIT);
    assert_eq!(refusal_of(&on, wait).await, RefusalKind::ValueErased);
    h.teardown().await;
}

/// Sends the signal `ask` to `id` and gives the ref that a reply wait takes.
async fn send_ask(
    h: &crate::durable_test_support::graph_harness::GraphTestHarness,
    id: uuid::Uuid,
) -> SentSignalRef {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: id,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.w".to_owned(),
        ),
        signal_name: "ask".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByKey("ask-1".to_owned()),
        request_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
            .expect("an id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the signal is sent");
    SentSignalRef {
        receiver: WorkflowRunLocation {
            workflow_run_id: id,
            retention_class_id: h.workflow_class_id,
        },
        dedup_digest: prepared.dedup_digest(),
    }
}

#[tokio::test]
async fn a_reply_wait_times_out_while_the_receiver_is_open_and_reads_a_zero_wait_once() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let sent = send_ask(&h, id).await;
    assert_eq!(
        run(
            &on,
            WaitReply {
                sent,
                max_wait: MaxWait(Duration::from_millis(100))
            }
        )
        .await
        .expect("the wait"),
        ReplyAnswer::TimedOut {
            receiver_state: WorkflowRunStateCode::Active
        }
    );
    assert_eq!(
        run(
            &on,
            WaitReply {
                sent,
                max_wait: MaxWait(Duration::ZERO)
            }
        )
        .await
        .expect("a wait of zero reads once"),
        ReplyAnswer::TimedOut {
            receiver_state: WorkflowRunStateCode::Active
        }
    );
    h.teardown().await;
}

/// The reads of a reply wait without a notice: 10 ms, doubled to 1 s. The read
/// after 1.27 s is the next one at 1.4 s; it comes at 2.27 s.
const BEFORE_THE_NEXT_POLL: Duration = Duration::from_millis(1_400);

#[tokio::test]
async fn a_reply_wait_wakes_at_the_run_done_notice_of_the_receiver_and_answers_not_coming() {
    let (h, on) = world().await;
    let on = Arc::new(on);
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let sent = send_ask(&h, id).await;
    let waiting = {
        let on = Arc::clone(&on);
        tokio::spawn(async move {
            let wait = WaitReply {
                sent,
                max_wait: MaxWait(LONG_WAIT),
            };
            let answer = run(&on, wait).await;
            (answer, Instant::now())
        })
    };
    tokio::time::sleep(BEFORE_THE_NEXT_POLL).await;
    assert!(
        !waiting.is_finished(),
        "the receiver is open: the wait waits"
    );
    durable_turn(&h, completes).await;
    send_owed_notices(&h).await;
    let noticed = Instant::now();
    let (answer, finished) = waiting.await.expect("the wait task");
    let after_notice = finished.saturating_duration_since(noticed);
    assert!(
        after_notice < Duration::from_millis(500),
        "the notice answered {after_notice:?} after the notice; the next poll is 0.87 s away"
    );
    assert_eq!(
        answer.expect("the wait"),
        ReplyAnswer::NotComing {
            cause: ReplyNotComingCause::SignalNotConsumed,
            receiver_end: RunEndKind::Completed,
        }
    );
    h.teardown().await;
}
