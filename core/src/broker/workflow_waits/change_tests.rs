//! Live PostgreSQL tests of the caller waits for a change of a workflow run
//! (`app.wait_change` and `app.wait_published` on a workflow run): the state
//! change and the published value that a `run_change` notice wakes, the
//! token rules, the limit, the pooled connection, the waiter row, and the
//! erased value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::process_listener::ProcessListener;
use crate::broker::published_values::{
    read_workflow_published_value, PublishedValueData, ReadWorkflowPublishedValueOutcome,
};
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{WorkflowRunState, WorkflowRunStateCode};
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::core::value_codec::{CodecContext, ValueCodec};
use crate::db::{
    CheckoutClass, ConnectPurpose, CorePool, TypedStatement, WorkDeadline, DEFAULT_SOCKET_SETTINGS,
};
use crate::workflow_engine::durable::{run_durable_wake_up, DurableContext, DurableRunOptions};
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};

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
    let client = crate::test_support::connect(h.db.url()).await;
    let _sent = client
        .query_one(
            "SELECT notices_sent FROM horsies.horsies_send_owed_notices(1000)",
            &[],
        )
        .await
        .expect("send the owed notices");
}

/// The count of waiter rows that callers hold on `run` (rows of step 0).
async fn caller_rows_on(h: &GraphTestHarness, run: Uuid) -> i64 {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM horsies.horsies_run_change_waiters \
             WHERE target_id = $1 AND waiter_step_seq = 0",
            &[&run],
        )
        .await
        .expect("count the caller rows")
        .get(0)
}

/// Waits (bounded) until `rows` caller rows are on `run`: the wait has
/// subscribed and registered.
async fn until_registered(h: &GraphTestHarness, run: Uuid, rows: i64) {
    for _attempt in 0..200 {
        if caller_rows_on(h, run).await == rows {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the wait did not register its row on run {run}");
}

fn state_request(run: Uuid, after: ChangeAfter, max_wait: Duration) -> ChangeWaitRequest<'static> {
    ChangeWaitRequest {
        workflow_run_id: run,
        fact: ChangeWaitedFact::State,
        after,
        max_wait: Some(max_wait),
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
    }
}

type WaitTask = JoinHandle<Result<ChangeWaitOutcome, ChangeWaitError>>;

fn spawn_wait(h: &GraphTestHarness, request: ChangeWaitRequest<'static>) -> WaitTask {
    let pool = Arc::clone(&h.pool);
    let listener = listener_of(h);
    tokio::spawn(async move {
        wait_workflow_run_change(&pool, &listener, StatementLog::Off, &request, None).await
    })
}

async fn wait_now(
    h: &GraphTestHarness,
    request: ChangeWaitRequest<'static>,
) -> Result<ChangeWaitOutcome, ChangeWaitError> {
    let listener = listener_of(h);
    wait_workflow_run_change(&h.pool, &listener, StatementLog::Off, &request, None).await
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
            crate::workflow_engine::quarantine::QuarantineDetail::code_raised(
                crate::workflow_engine::quarantine::CodePlace::DurableFunctionBody,
                "the code raises",
            ),
        ))
    })
}

/// Publishes `"one"`, then yields.
fn publishes_one(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _ = ctx.publish("status", b"\"one\"").await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// Replays `"one"`, publishes `"two"`, then yields.
fn publishes_two(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _ = ctx.publish("status", b"\"one\"").await?;
        let _ = ctx.publish("status", b"\"two\"").await?;
        Ok(DurableBodyResult::Yield)
    })
}

/// Replays `"one"` and `"two"`, publishes `"three"` and completes.
fn publishes_three_and_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _ = ctx.publish("status", b"\"one\"").await?;
        let _ = ctx.publish("status", b"\"two\"").await?;
        let _ = ctx.publish("status", b"\"three\"").await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

fn single_conn_pool(url: &str) -> CorePool {
    use crate::db::{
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
        protocol: StatementProtocol::PreparedPerConnection,
    };
    CorePool::on_checkout_runtime(plan, Arc::new(connect))
}

fn token_of_state(outcome: &ChangeWaitOutcome) -> (WorkflowRunState, ChangeToken) {
    let ChangeWaitOutcome::StateChanged { state, token } = outcome else {
        panic!("expected a state change, got {outcome:?}");
    };
    (*state, *token)
}

fn token_and_text_of_value(outcome: &ChangeWaitOutcome) -> (ChangeToken, Vec<u8>) {
    let ChangeWaitOutcome::PublishedValue {
        value: PublishedValueData::Decoded(plain),
        token,
    } = outcome
    else {
        panic!("expected a decoded published value, got {outcome:?}");
    };
    (*token, plain.clone())
}

#[tokio::test]
async fn a_change_wait_with_no_token_answers_at_once_with_the_current_state() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let answer = wait_now(&h, state_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (state, token) = token_of_state(&answer);
    assert_eq!(state, WorkflowRunState::Active);
    assert_eq!(token, ChangeToken::of_state(run, WorkflowRunState::Active));
    assert_eq!(caller_rows_on(&h, run).await, 0, "an answer leaves no row");
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_answers_the_next_state_change_after_its_token() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", yields).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let after = ChangeAfter::Token(ChangeToken::of_state(run, WorkflowRunState::Active));
    let waiter = spawn_wait(&h, state_request(run, after, LONG_WAIT));
    until_registered(&h, run, 1).await;
    assert!(!waiter.is_finished(), "no change yet: the wait waits");
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    send_owed_notices(&h).await;
    let answer = waiter.await.expect("the wait task").expect("the wait");
    let (state, token) = token_of_state(&answer);
    assert_eq!(state, WorkflowRunState::Paused);
    assert_eq!(token, ChangeToken::of_state(run, WorkflowRunState::Paused));
    assert_eq!(caller_rows_on(&h, run).await, 0, "an answer leaves no row");
    h.teardown().await;
}

#[tokio::test]
async fn a_change_wait_answers_a_change_that_committed_before_its_first_read() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let after = ChangeAfter::Token(ChangeToken::of_state(run, WorkflowRunState::Active));
    let answer = wait_now(&h, state_request(run, after, LONG_WAIT))
        .await
        .expect("the wait");
    assert_eq!(token_of_state(&answer).0, WorkflowRunState::Paused);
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
    let after = ChangeAfter::Token(ChangeToken::of_state(run, WorkflowRunState::Quarantined));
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
    assert_eq!(caller_rows_on(&h, run).await, 0, "a timeout leaves no row");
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
        ChangeAfter::Token(ChangeToken::of_state(run, WorkflowRunState::Active)),
        Duration::from_secs(3),
    );
    let waiting_pool = Arc::clone(&wait_pool);
    let waiter = tokio::spawn(async move {
        wait_workflow_run_change(&waiting_pool, &listener, StatementLog::Off, &request, None).await
    });
    until_registered(&h, run, 1).await;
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
async fn a_change_wait_refuses_a_token_of_another_run_and_a_token_of_another_fact() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let other: Uuid = mint_workflow_id().expect("an id");
    let foreign = ChangeAfter::Token(ChangeToken::of_state(other, WorkflowRunState::Active));
    assert_eq!(
        wait_now(&h, state_request(run, foreign, LONG_WAIT))
            .await
            .expect("the wait"),
        ChangeWaitOutcome::TokenOfAnotherRun {
            token_run_id: other,
            wait_run_id: run,
        }
    );
    let published_token = ChangeAfter::Token(ChangeToken::of_published_step(run, 3));
    assert_eq!(
        wait_now(&h, state_request(run, published_token, LONG_WAIT))
            .await
            .expect("the wait"),
        ChangeWaitOutcome::TokenOfAnotherFact {
            workflow_run_id: run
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
        Err(ChangeWaitError::InvalidLimit(
            WaitLimitRefused::ZeroDuration
        ))
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_on_a_workflow_run_answers_the_next_publish() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let seen = wait_now(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (token, plain) = token_and_text_of_value(&seen);
    assert_eq!(plain, b"\"one\"");
    let waiter = spawn_wait(
        &h,
        status_request(run, ChangeAfter::Token(token), LONG_WAIT),
    );
    until_registered(&h, run, 1).await;
    assert!(!waiter.is_finished(), "nothing newer is published");
    let second = h.durable_turn_of("dur.w", publishes_two).await;
    assert!(matches!(second.outcome, DurableTurnOutcome::Yield { .. }));
    send_owed_notices(&h).await;
    let answer = waiter.await.expect("the wait task").expect("the wait");
    let (next_token, plain) = token_and_text_of_value(&answer);
    assert_eq!(plain, b"\"two\"");
    assert_ne!(next_token, token, "the next token names the newer publish");
    assert_eq!(caller_rows_on(&h, run).await, 0, "an answer leaves no row");
    h.teardown().await;
}

#[tokio::test]
async fn a_published_value_wait_on_a_workflow_run_answers_the_end_of_the_run() {
    let h = durable_fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", publishes_one).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    let seen = wait_now(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT))
        .await
        .expect("the wait");
    let (token, _plain) = token_and_text_of_value(&seen);
    let waiter = spawn_wait(
        &h,
        status_request(run, ChangeAfter::Token(token), LONG_WAIT),
    );
    until_registered(&h, run, 1).await;
    let last = h
        .durable_turn_of("dur.w", publishes_three_and_completes)
        .await;
    assert!(matches!(last.outcome, DurableTurnOutcome::Completed { .. }));
    send_owed_notices(&h).await;
    let answer = waiter.await.expect("the wait task").expect("the wait");
    let (_token, plain) = token_and_text_of_value(&answer);
    assert_eq!(
        plain, b"\"three\"",
        "the publish that ended the run answers the wait"
    );
    let detail = h.read_run(run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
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
            nodes: vec![GraphNodeSpec::task(0, "a", node, vec![])],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        })
    });
    let run = h.start_graph("wf.pub", 1, b"{}").await;
    let waiter = spawn_wait(&h, status_request(run, ChangeAfter::NotSeenYet, LONG_WAIT));
    until_registered(&h, run, 1).await;
    let _ = h.drive_until_quiescent(None, 50).await;
    send_owed_notices(&h).await;
    let answer = waiter.await.expect("the wait task").expect("the wait");
    let (token, plain) = token_and_text_of_value(&answer);
    assert_eq!(plain, br#"{"progress":50}"#);
    assert_eq!(token, ChangeToken::of_published_step(run, 0));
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
        ..DurableRunOptions::default()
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
        &listener,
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
    };
    let refused = wait_now(&h, request).await;
    assert!(matches!(
        refused,
        Err(ChangeWaitError::ValueNameNotDeclared { workflow_run_id, ref value_name })
            if workflow_run_id == run && value_name == "not_declared"
    ));
    h.teardown().await;
}
