//! Live PostgreSQL tests of the caller waits for a change of a workflow run (`app.wait_change` and `app.wait_published` on a workflow run): the state change and the published value that a `run_change` notice wakes, the token rules, the limit, the pooled connection, the waiter row, and the erased value.

use crate::durable::frontier::{run_durable_wake_up, DurableContext, DurableRunOptions};
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_db::db::{
    CheckoutClass, ConnectPurpose, CorePool, TypedStatement, WorkDeadline,
};
use perennial_core_db::db_test_support::listening::until_the_wait_listens;
use perennial_core_db::db_test_support::silent_server::SilentServer;
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState, WorkflowRunStateCode};
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::process_listener::ProcessListener;
use perennial_core_store::broker::published_values::{
    read_workflow_published_value, PublishedValueData, ReadWorkflowPublishedValueOutcome,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::broker::workflow_waits::{
    wait_workflow_run_change, ChangeAfter, ChangeWaitError, ChangeWaitOutcome, ChangeWaitRequest,
    ChangeWaitedFact, NotedReads,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

const LONG_WAIT: Duration = Duration::from_secs(60);

/// A durable function with the declared published value `status`.
async fn durable_fixture() -> GraphTestHarness {
    let spec = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.w")
    }
    .with_published_value("status");
    GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await
}

fn listener_of(h: &GraphTestHarness) -> ProcessListener {
    ProcessListener::on_session_url(h.db.url(), DEFAULT_SOCKET_SETTINGS, ConnectPurpose::Writes)
}

async fn send_owed_notices(h: &GraphTestHarness) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _sent = client
        .query_one(
            "SELECT notices_sent FROM perennial.perennial_send_owed_notices(1000)",
            &[],
        )
        .await
        .expect("send the owed notices");
}

/// The count of rows in the change waiters of durable function runs: a caller wait writes none.
async fn waiter_rows(h: &GraphTestHarness) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_run_change_waiters",
            &[],
        )
        .await
        .expect("count the waiter rows")
        .get(0)
}

/// The `run_change` notices of `run` that wait in the outbox.
async fn owed_run_changes(h: &GraphTestHarness, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE channel = 'run_change' AND payload = $1",
            &[&run.to_string()],
        )
        .await
        .expect("count the owed notices")
        .get(0)
}

/// The `state_change_seq` of the run row.
async fn state_change_seq_of(h: &GraphTestHarness, run: Uuid) -> i32 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT state_change_seq FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the counter")
        .get(0)
}

/// The registered id of the published value `status`.
async fn status_value_name_id(h: &GraphTestHarness) -> i32 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT value_name_id FROM perennial.perennial_value_names WHERE owner_kind = 2 AND name = 'status'",
            &[],
        )
        .await
        .expect("read the value name id")
        .get(0)
}

/// A slice far longer than any test: an answer inside the test came from the notice.
const SLICE_BEYOND_THE_TEST: Duration = Duration::from_secs(120);

fn state_request(run: Uuid, after: ChangeAfter, max_wait: Duration) -> ChangeWaitRequest<'static> {
    ChangeWaitRequest {
        workflow_run_id: run,
        fact: ChangeWaitedFact::State,
        after,
        max_wait: Some(max_wait),
        repoll_slice: SLICE_BEYOND_THE_TEST,
        good_reads: NotedReads::NotNoted,
    }
}

fn status_request(run: Uuid, after: ChangeAfter, max_wait: Duration) -> ChangeWaitRequest<'static> {
    ChangeWaitRequest {
        workflow_run_id: run,
        fact: ChangeWaitedFact::PublishedValue {
            value_name: "status",
        },
        after,
        max_wait: Some(max_wait),
        repoll_slice: SLICE_BEYOND_THE_TEST,
        good_reads: NotedReads::NotNoted,
    }
}

type WaitTask = JoinHandle<Result<ChangeWaitOutcome, ChangeWaitError>>;

fn spawn_wait(h: &GraphTestHarness, request: ChangeWaitRequest<'static>) -> WaitTask {
    let pool = Arc::clone(&h.pool);
    let listener = listener_of(h);
    tokio::spawn(async move {
        wait_workflow_run_change(&pool, Some(&listener), StatementLog::Off, &request, None).await
    })
}

async fn wait_now(
    h: &GraphTestHarness,
    request: ChangeWaitRequest<'static>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let listener = listener_of(h);
    wait_workflow_run_change(&h.pool, Some(&listener), StatementLog::Off, &request, None).await
}

fn yields(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

fn raises(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Err(DurableBodyError::Quarantine(
            perennial_core_store::workflow_engine::quarantine::QuarantineDetail::code_raised(
                perennial_core_store::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
                "the code raises",
            ),
        ))
    })
}

/// Publishes `"one"`, then yields.
fn publishes_one(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// Replays `"one"`, publishes `"two"`, then yields.
fn publishes_two(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        ctx.publish("status", b"\"two\"").await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// Replays `"one"` and `"two"`, publishes `"three"` and completes.
fn publishes_three_and_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        ctx.publish("status", b"\"two\"").await?;
        ctx.publish("status", b"\"three\"").await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

fn single_conn_pool(url: &str) -> CorePool {
    use perennial_core_db::db::{
        parse_connection_url, ConnectPlan, ConnectionAge, ConnectionEnvironment, IdlePing,
        PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
    };
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(url, &env)
        .expect("parse test url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("connect plan");
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(1, Reserve::NoReserve).expect("single connection sizing"),
        checkout_wait: Duration::from_secs(2),
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

fn state_answer(outcome: &ChangeWaitOutcome) -> (WorkflowRunState, ChangeToken, u32) {
    let ChangeWaitOutcome::StateChanged {
        state,
        token,
        skipped,
    } = outcome
    else {
        panic!("expected a state change, got {outcome:?}");
    };
    (*state, *token, *skipped)
}

fn value_answer(outcome: &ChangeWaitOutcome) -> (ChangeToken, Vec<u8>, u32) {
    let ChangeWaitOutcome::PublishedValue {
        value: PublishedValueData::Decoded(plain),
        token,
        skipped,
    } = outcome
    else {
        panic!("expected a decoded published value, got {outcome:?}");
    };
    (*token, plain.clone(), *skipped)
}

/// Publishes `"one"`, then completes.
fn publishes_one_and_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        ctx.publish("status", b"\"one\"").await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

#[tokio::test]
async fn a_change_wait_with_no_token_answers_at_once_with_the_current_state() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let answer = wait_now(&h, state_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (state, token, skipped) = state_answer(&answer);
    assert_eq!(state, WorkflowRunState::Active);
    assert_eq!(token, ChangeToken::of_state_change_seq(run, 1));
    assert_eq!(skipped, 0, "no token: nothing was skipped");
    assert_eq!(waiter_rows(&h).await, 0, "a caller wait writes no row");
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_answers_the_next_state_change_after_its_token_through_the_notice() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", yields).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1));
    let waiter = spawn_wait(&h, state_request(run, after, LONG_WAIT));
    until_the_wait_listens(h.db.url()).await;
    assert!(!waiter.is_finished(), "no change yet: the wait waits");
    assert_eq!(waiter_rows(&h).await, 0, "a waiting caller writes no row");
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    send_owed_notices(&h).await;
    let answer = tokio::time::timeout(Duration::from_secs(20), waiter)
        .await
        .expect("the notice wakes the wait long before its slice")
        .expect("the wait task")
        .expect("the wait");
    let (state, token, skipped) = state_answer(&answer);
    assert_eq!(state, WorkflowRunState::Paused);
    assert_eq!(token, ChangeToken::of_state_change_seq(run, 2));
    assert_eq!(skipped, 0);
    assert_eq!(waiter_rows(&h).await, 0, "an answer leaves no row");
    h.teardown().await;
}

/// The LISTEN of the wait hangs: the server of its session URL accepts the
/// connection and never answers. The wait reads at each slice meanwhile, so
/// it answers a change long before the LISTEN gives up.
#[tokio::test]
async fn a_change_wait_whose_listen_hangs_answers_a_change_at_its_slice() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let server = SilentServer::start().await;
    let listener = ProcessListener::on_session_url(
        &server.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1));
    let request = ChangeWaitRequest {
        repoll_slice: Duration::from_millis(50),
        ..state_request(run, after, LONG_WAIT)
    };
    let log = StatementLog::Off;
    let wait = wait_workflow_run_change(&h.pool, Some(&listener), log, &request, None);
    let started = Instant::now();
    let (answer, _connection) = tokio::join!(wait, async {
        let connection = server.client_connected().await;
        h.command_applies(run, WorkflowRunCommandAction::Pause)
            .await;
        connection
    });
    let answered_after = started.elapsed();
    let (state, token, _skipped) = state_answer(&answer.expect("the wait"));
    assert_eq!(state, WorkflowRunState::Paused);
    assert_eq!(token, ChangeToken::of_state_change_seq(run, 2));
    assert!(
        answered_after < Duration::from_secs(5),
        "answered after {answered_after:?}: a slice is 50 ms, and the connect of a LISTEN that \
         hangs gives up after 10 s"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_answers_a_state_that_changed_and_changed_back_between_two_reads() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1));
    let answer = wait_now(&h, state_request(run, after, LONG_WAIT))
        .await
        .expect("the wait");
    let (state, token, skipped) = state_answer(&answer);
    assert_eq!(state, WorkflowRunState::Active, "the state is the one seen");
    assert_eq!(token, ChangeToken::of_state_change_seq(run, 3));
    assert_eq!(skipped, 1, "the pause between the token and the answer");
    h.teardown().await;
}

#[tokio::test]
async fn a_state_wait_is_not_woken_by_a_publish_and_the_counter_rises_only_at_a_state_change() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let published = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(
        published.outcome,
        DurableTurnOutcome::Yield { .. }
    ));
    assert_eq!(state_change_seq_of(&h, run).await, 1, "a publish keeps it");
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1));
    let answer = wait_now(&h, state_request(run, after, Duration::from_millis(300)))
        .await
        .expect("the wait");
    assert_eq!(
        answer,
        ChangeWaitOutcome::TimedOut {
            workflow_run_id: run,
            state: WorkflowRunStateCode::Active,
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_with_no_listener_reads_at_each_slice() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1));
    let mut request = state_request(run, after, LONG_WAIT);
    request.repoll_slice = Duration::from_millis(50);
    let pool = Arc::clone(&h.pool);
    let waiter = tokio::spawn(async move {
        wait_workflow_run_change(&pool, None, StatementLog::Off, &request, None).await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiter.is_finished());
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let answer = tokio::time::timeout(Duration::from_secs(20), waiter)
        .await
        .expect("the slice reads the change")
        .expect("the wait task")
        .expect("the wait");
    assert_eq!(state_answer(&answer).0, WorkflowRunState::Paused);
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_times_out_with_the_state_it_saw() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let raised = h.durable_turn_of("dur.w", raises).await;
    assert!(matches!(
        raised.outcome,
        DurableTurnOutcome::Quarantined { .. }
    ));
    let seq = state_change_seq_of(&h, run).await;
    let after = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, seq));
    let answer = wait_now(&h, state_request(run, after, Duration::from_millis(300)))
        .await
        .expect("the wait");
    assert_eq!(
        answer,
        ChangeWaitOutcome::TimedOut {
            workflow_run_id: run,
            state: WorkflowRunStateCode::Quarantined,
        }
    );
    assert_eq!(waiter_rows(&h).await, 0, "a timeout leaves no row");
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_holds_no_pooled_connection() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let wait_pool = Arc::new(single_conn_pool(h.db.url()));
    let listener = listener_of(&h);
    let request = state_request(
        run,
        ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1)),
        Duration::from_secs(3),
    );
    let waiting_pool = Arc::clone(&wait_pool);
    let waiter = tokio::spawn(async move {
        wait_workflow_run_change(
            &waiting_pool,
            Some(&listener),
            StatementLog::Off,
            &request,
            None,
        )
        .await
    });
    until_the_wait_listens(h.db.url()).await;
    let ping = TypedStatement::new("test_change_wait_ping", "SELECT 1::int4", &[]);
    wait_pool
        .query(
            CheckoutClass::Batch,
            &ping.bind().finish(),
            WorkDeadline::caller_work(Duration::from_secs(1)),
        )
        .await
        .expect("a change wait holds no pooled connection while it waits");
    let answer = waiter.await.expect("the wait task").expect("the wait");
    assert!(matches!(answer, ChangeWaitOutcome::TimedOut { .. }));
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_refuses_a_token_of_another_run_another_fact_and_another_value() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let other: Uuid = mint_workflow_id().expect("an id");
    let foreign = ChangeAfter::Token(ChangeToken::of_state_change_seq(other, 1));
    assert_eq!(
        wait_now(&h, state_request(run, foreign, LONG_WAIT))
            .await
            .expect("the wait"),
        ChangeWaitOutcome::TokenOfAnotherRun {
            token_run_id: other,
            wait_run_id: run,
        }
    );
    let name_id = status_value_name_id(&h).await;
    let published_token = ChangeAfter::Token(ChangeToken::of_published(run, name_id, 3));
    assert_eq!(
        wait_now(&h, state_request(run, published_token, LONG_WAIT))
            .await
            .expect("the wait"),
        ChangeWaitOutcome::TokenOfAnotherFact {
            workflow_run_id: run
        }
    );
    let state_token = ChangeAfter::Token(ChangeToken::of_state_change_seq(run, 1));
    assert_eq!(
        wait_now(&h, status_request(run, state_token, LONG_WAIT))
            .await
            .expect("the wait"),
        ChangeWaitOutcome::TokenOfAnotherFact {
            workflow_run_id: run
        }
    );
    let other_value = ChangeAfter::Token(ChangeToken::of_published(run, name_id + 1000, 1));
    assert_eq!(
        wait_now(&h, status_request(run, other_value, LONG_WAIT))
            .await
            .expect("the wait"),
        ChangeWaitOutcome::TokenOfAnotherValue {
            workflow_run_id: run,
            token_value_name_id: name_id + 1000,
            wait_value_name_id: name_id,
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_answers_the_absence_of_a_run_and_refuses_a_zero_limit() {
    let h = durable_fixture().await;
    let absent: Uuid = mint_workflow_id().expect("an id");
    let answer = wait_now(
        &h,
        state_request(absent, ChangeAfter::NotSeenYet, LONG_WAIT),
    )
    .await
    .expect("the wait");
    assert!(matches!(
        answer,
        ChangeWaitOutcome::Absent { workflow_run_id, .. } if workflow_run_id == absent
    ));
    let zero = state_request(absent, ChangeAfter::NotSeenYet, Duration::ZERO);
    assert!(matches!(
        wait_now(&h, zero).await,
        Ok(ChangeWaitOutcome::Absent { workflow_run_id, .. }) if workflow_run_id == absent
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_on_a_workflow_run_answers_the_next_publish_through_the_notice() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let seen = wait_now(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (token, plain, skipped) = value_answer(&seen);
    assert_eq!(plain, b"\"one\"");
    assert_eq!(skipped, 0);
    let name_id = status_value_name_id(&h).await;
    assert_eq!(token, ChangeToken::of_published(run, name_id, 1));
    let waiter = spawn_wait(
        &h,
        status_request(run, ChangeAfter::Token(token), LONG_WAIT),
    );
    until_the_wait_listens(h.db.url()).await;
    assert!(!waiter.is_finished(), "nothing newer is published");
    assert_eq!(waiter_rows(&h).await, 0, "a waiting caller writes no row");
    let second = h.durable_turn_of("dur.w", publishes_two).await;
    assert!(matches!(second.outcome, DurableTurnOutcome::Yield { .. }));
    send_owed_notices(&h).await;
    let answer = tokio::time::timeout(Duration::from_secs(20), waiter)
        .await
        .expect("the notice wakes the wait long before its slice")
        .expect("the wait task")
        .expect("the wait");
    let (next_token, plain, skipped) = value_answer(&answer);
    assert_eq!(plain, b"\"two\"");
    assert_eq!(next_token, ChangeToken::of_published(run, name_id, 2));
    assert_eq!(skipped, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_counts_the_publishes_that_it_skipped() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let seen = wait_now(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (token, _plain, _skipped) = value_answer(&seen);
    let second = h.durable_turn_of("dur.w", publishes_two).await;
    assert!(matches!(second.outcome, DurableTurnOutcome::Yield { .. }));
    let third = h
        .durable_turn_of("dur.w", publishes_three_and_completes)
        .await;
    assert!(matches!(
        third.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let answer = wait_now(
        &h,
        status_request(run, ChangeAfter::Token(token), LONG_WAIT),
    )
    .await
    .expect("the wait");
    let (_token, plain, skipped) = value_answer(&answer);
    assert_eq!(plain, b"\"three\"");
    assert_eq!(
        skipped, 1,
        "the publish of \"two\" only: the end does not count"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_answers_the_publish_that_ended_the_run() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let seen = wait_now(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (token, _plain, _skipped) = value_answer(&seen);
    let waiter = spawn_wait(
        &h,
        status_request(run, ChangeAfter::Token(token), LONG_WAIT),
    );
    until_the_wait_listens(h.db.url()).await;
    let last = h
        .durable_turn_of("dur.w", publishes_three_and_completes)
        .await;
    assert!(matches!(last.outcome, DurableTurnOutcome::Completed { .. }));
    send_owed_notices(&h).await;
    let answer = tokio::time::timeout(Duration::from_secs(20), waiter)
        .await
        .expect("the notice wakes the wait")
        .expect("the wait task")
        .expect("the wait");
    let (_token, plain, _skipped) = value_answer(&answer);
    assert_eq!(
        plain, b"\"three\"",
        "the publish that ended the run answers the wait"
    );
    let detail = h.read_run(run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_on_a_run_that_ended_with_no_newer_publish_answers_at_once() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let done = h
        .durable_turn_of("dur.w", publishes_one_and_completes)
        .await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    let seen = wait_now(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (token, _plain, _skipped) = value_answer(&seen);
    let started = tokio::time::Instant::now();
    let answer = wait_now(
        &h,
        status_request(run, ChangeAfter::Token(token), LONG_WAIT),
    )
    .await
    .expect("the wait");
    assert_eq!(
        answer,
        ChangeWaitOutcome::NoMoreValues {
            workflow_run_id: run,
            end: RunEndKind::Completed,
        }
    );
    assert!(started.elapsed() < Duration::from_secs(10), "at once");
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_answers_the_publish_of_the_first_node_of_a_graph() {
    let spec = WorkflowSpecConfig::graph("wf.pub").with_published_value("status");
    let mut h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_json(&json!({"progress": 50}))
    });
    h.register_builder("wf.pub", 1, |_| {
        let mut node = GraphTaskNodeSpec::new("t.a");
        node.publish_as = Some("status".to_owned());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "a", node, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.pub", 1, b"{}").await;
    let waiter = spawn_wait(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT));
    until_the_wait_listens(h.db.url()).await;
    let _ = h.drive_until_quiescent(None, 50).await;
    send_owed_notices(&h).await;
    let answer = tokio::time::timeout(Duration::from_secs(20), waiter)
        .await
        .expect("the notice wakes the wait")
        .expect("the wait task")
        .expect("the wait");
    let (token, plain, _skipped) = value_answer(&answer);
    assert_eq!(plain, br#"{"progress":50}"#);
    let name_id = status_value_name_id(&h).await;
    assert_eq!(
        token,
        ChangeToken::of_published(run, name_id, 1),
        "node 0 publishes at step 0, and its token still reads back"
    );
    assert_eq!(ChangeToken::from_bytes(&token.to_bytes()), Ok(token));
    h.teardown().await;
}

/// The writers that change the state of a workflow run, or publish a value of it, each owe one
/// `run_change` with no waiter anywhere.
#[tokio::test]
async fn each_writer_of_a_state_change_or_a_publish_owes_run_change_with_no_waiter() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    assert_eq!(owed_run_changes(&h, run).await, 0, "a start owes none");
    let published = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(
        published.outcome,
        DurableTurnOutcome::Yield { .. }
    ));
    assert_eq!(owed_run_changes(&h, run).await, 1, "the durable publish");
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    assert_eq!(owed_run_changes(&h, run).await, 2, "the pause command");
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    assert_eq!(owed_run_changes(&h, run).await, 3, "the resume command");
    let other = h.start_graph("dur.w", 1, b"{}").await;
    let raised = h.durable_turn_of("dur.w", raises).await;
    assert!(matches!(
        raised.outcome,
        DurableTurnOutcome::Quarantined { .. }
    ));
    assert_eq!(
        owed_run_changes(&h, run).await + owed_run_changes(&h, other).await,
        4
    );
    let ended = h
        .durable_turn_of("dur.w", publishes_three_and_completes)
        .await;
    assert!(matches!(
        ended.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    assert!(owed_run_changes(&h, run).await >= 3);
    h.teardown().await;
}

/// A change that no caller waits for still raises the counter once and owes one notice.
#[tokio::test]
async fn one_transaction_owes_one_run_change_per_run_and_a_second_transaction_owes_another() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .batch_execute(&format!(
            "BEGIN; \
             SELECT perennial.perennial_owe_run_change('{run}'); \
             SELECT perennial.perennial_owe_run_change('{run}'); \
             COMMIT; \
             BEGIN; \
             SELECT perennial.perennial_owe_run_change('{run}'); \
             COMMIT;"
        ))
        .await
        .expect("owe the notices");
    assert_eq!(owed_run_changes(&h, run).await, 2);
    h.teardown().await;
}

/// The explicit owe replaced a row trigger: the change notice table has none.
#[tokio::test]
async fn the_change_notice_table_has_no_trigger_and_no_run_change_trigger_function_exists() {
    let h = durable_fixture().await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let triggers: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_trigger \
             WHERE tgrelid = 'perennial.perennial_run_change_notices'::regclass AND NOT tgisinternal",
            &[],
        )
        .await
        .expect("count the triggers")
        .get(0);
    assert_eq!(triggers, 0);
    let functions: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
             WHERE n.nspname = 'perennial' AND p.proname = 'perennial_owe_run_change_notice'",
            &[],
        )
        .await
        .expect("count the functions")
        .get(0);
    assert_eq!(functions, 0);
    h.teardown().await;
}

/// A codec of one key that can erase it.
struct ErasableCodec {
    erased: AtomicBool,
}

impl ValueCodec for ErasableCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ 0x5a).collect()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        match self.erased.load(Ordering::SeqCst) {
            true => None,
            false => Some(data.iter().map(|byte| byte ^ 0x5a).collect()),
        }
    }
}

async fn read_status(
    h: &GraphTestHarness,
    location: WorkflowRunLocation,
    codec: &dyn ValueCodec,
) -> ReadWorkflowPublishedValueOutcome {
    read_workflow_published_value(&h.pool, StatementLog::Off, location, "status", Some(codec))
        .await
        .expect("the read")
}

#[tokio::test]
async fn an_erased_published_value_of_a_workflow_run_reads_value_erased() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let codec = Arc::new(ErasableCodec {
        erased: AtomicBool::new(false),
    });
    let begun = h.begin_next_wake_up_of("dur.w").await;
    let options = DurableRunOptions {
        codec: Arc::clone(&codec) as Arc<dyn ValueCodec>,
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        publishes_one,
    )
    .await
    .expect("the durable wake-up");
    assert!(matches!(report.outcome, DurableTurnOutcome::Yield { .. }));
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    };
    let ReadWorkflowPublishedValueOutcome::Found(found) =
        read_status(&h, location, codec.as_ref()).await
    else {
        panic!("the published value reads");
    };
    assert_eq!(
        found.value,
        PublishedValueData::Decoded(b"\"one\"".to_vec())
    );
    assert_eq!(found.publish_count, 1);
    codec.erased.store(true, Ordering::SeqCst);
    let ReadWorkflowPublishedValueOutcome::Found(found) =
        read_status(&h, location, codec.as_ref()).await
    else {
        panic!("the erased value reads");
    };
    assert!(matches!(found.value, PublishedValueData::Erased(_)));
    let listener = listener_of(&h);
    let request = status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT);
    let answer = wait_workflow_run_change(
        &h.pool,
        Some(&listener),
        StatementLog::Off,
        &request,
        Some(codec.as_ref()),
    )
    .await
    .expect("the wait");
    assert!(
        matches!(
            answer,
            ChangeWaitOutcome::PublishedValue {
                value: PublishedValueData::Erased(_),
                ..
            }
        ),
        "the wait answers an erased value as erased: {answer:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_refuses_a_name_that_the_workflow_does_not_declare() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let request = ChangeWaitRequest {
        workflow_run_id: run,
        fact: ChangeWaitedFact::PublishedValue {
            value_name: "not_declared",
        },
        after: ChangeAfter::NotSeenYet,
        max_wait: Some(LONG_WAIT),
        repoll_slice: SLICE_BEYOND_THE_TEST,
        good_reads: NotedReads::NotNoted,
    };
    let refused = wait_now(&h, request).await;
    assert!(matches!(
        refused,
        Err(ChangeWaitError::ValueNameNotDeclared { workflow_run_id, ref value_name })
            if workflow_run_id == run && value_name == "not_declared"
    ));
    h.teardown().await;
}
