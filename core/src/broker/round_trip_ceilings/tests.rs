//! Statement-counting tests: one per path of the signed table. Each warms
//! the pool first (a first use of a connection prepares its statements), then
//! counts the statements that one call sends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::{
    RoundTrips, BEGIN_PLAIN, BEGIN_STEP, CLAIM_ONE_CAPPED_POOL, CLAIM_UNCAPPED, END_BATCH_ONE_ITEM,
    INPUT_READ_PLAIN, INPUT_READ_STEP, SEND_ONE_KEYED, SEND_ONE_UNKEYED, TYPED_WAIT_ENDED,
    TYPED_WAIT_LIVE, TYPED_WORKFLOW_WAIT_ENDED, TYPED_WORKFLOW_WAIT_LIVE, WAKE_UP_BEGIN,
    WAKE_UP_CLAIM, WORKFLOW_START,
};
use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, read_task_run_inputs, BeginAttemptItem,
    ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest, ClaimedAttempt, SkippedTaskNameIds,
    TaskRunInputKey,
};
use crate::broker::client_family::ClientFamily;
use crate::broker::connect::{connect_process, ConnectingProcess};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::registries::ExecutionMode;
use crate::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
    StartWorkflowItemOutcome, WorkflowStartItem,
};
use crate::catalog::{AttemptEndedBy, SeatEndCode};
use crate::client::connected::ConnectedScope;
use crate::client::{Connected, FaultSeam};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::lifecycle::AttemptFence;
use crate::core::task::SendOnce;
use crate::core::value_codec::NoValueCodec;
use crate::db::CorePool;
use crate::operations::reads::{
    ExpectedDefinition, WaitTaskRun, WaitWorkflowRun,
};
use crate::operations::{dispatch, CallMode, CoreOperation};
use crate::refusal::{RegisteredName, TaskRunId, WorkflowRunId};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig,
};
use crate::workflow_engine::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};

/// The wait that expires at once after its first read: one read, no loop.
const FIRST_READ_ONLY: Duration = Duration::from_nanos(1);

/// Runs `work` and gives the statements that the connections of `pool` sent
/// meanwhile, with its answer.
async fn counted<T, F: Future<Output = T>>(pool: &CorePool, work: F) -> (RoundTrips, T) {
    let before = pool.statements_sent();
    let answer = work.await;
    (pool.statements_sent() - before, answer)
}

/// Pins `count` under `ceiling` and prints the pair for the report.
fn within(path: &str, count: RoundTrips, ceiling: RoundTrips) {
    eprintln!("ROUND_TRIPS {path} = {count} (ceiling {ceiling})");
    assert!(
        count <= ceiling,
        "{path} took {count} round trips; its signed ceiling is {ceiling}"
    );
}

async fn send_item(fx: &TaskSendFixture, item: &TaskSendItem) -> Uuid {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare send");
    let answer = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

async fn route_of(fx: &TaskSendFixture, queue: &str, priority: i16) -> ClaimRouteInput {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues[queue];
    let route_id: i32 = client
        .query_one(
            "SELECT route_id FROM horsies.horsies_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&queue_id],
        )
        .await
        .expect("the route of the queue")
        .get(0);
    ClaimRouteInput {
        route_id,
        queue_id,
        queue_priority: priority,
        execution_mode: ExecutionMode::Isolated,
    }
}

fn claim_one(worker_id: i32, route: ClaimRouteInput) -> ClaimAttemptsRequest {
    ClaimAttemptsRequest {
        worker_id,
        routes: vec![route],
        limit: 1,
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
    }
}

async fn claim_one_of(fx: &TaskSendFixture, route: ClaimRouteInput) -> ClaimedAttempt {
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &claim_one(fx.ids.worker_id, route),
    )
    .await
    .expect("claim");
    claimed.claimed.into_iter().next().expect("one row due")
}

#[tokio::test]
async fn a_send_of_one_unkeyed_item_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _warm = send_item(&fx, &item).await;
    let (count, _) = counted(&fx.core, send_item(&fx, &item)).await;
    within("send, one unkeyed item", count, SEND_ONE_UNKEYED);
}

#[tokio::test]
async fn a_send_of_one_keyed_item_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let keyed = |key: &str| {
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.once = Some(SendOnce::new(key, 3600).expect("a key"));
        item
    };
    let _warm = send_item(&fx, &keyed("warm")).await;
    let (count, _) = counted(&fx.core, send_item(&fx, &keyed("measured"))).await;
    within("send, one keyed item", count, SEND_ONE_KEYED);
}

#[tokio::test]
async fn an_uncapped_claim_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _warm_a = send_item(&fx, &item).await;
    let _warm_b = claim_one_of(&fx, route).await;
    let _due = send_item(&fx, &item).await;
    let (count, claimed) = counted(
        &fx.core,
        claim_attempts(
            &fx.core,
            StatementLog::Off,
            &claim_one(fx.ids.worker_id, route),
        ),
    )
    .await;
    assert_eq!(claimed.expect("claim").claimed.len(), 1);
    within("claim, uncapped", count, CLAIM_UNCAPPED);
}

#[tokio::test]
async fn a_claim_on_one_capped_pool_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "capped", 30).await;
    let item = TaskSendItem::new("capped_task", fx.period_14d_class, b"{}".to_vec());
    let _warm_a = send_item(&fx, &item).await;
    let _warm_b = claim_one_of(&fx, route).await;
    let _due = send_item(&fx, &item).await;
    let (count, claimed) = counted(
        &fx.core,
        claim_attempts(
            &fx.core,
            StatementLog::Off,
            &claim_one(fx.ids.worker_id, route),
        ),
    )
    .await;
    assert_eq!(claimed.expect("claim").claimed.len(), 1);
    within("claim, one capped pool", count, CLAIM_ONE_CAPPED_POOL);
}

/// A plain attempt that is claimed, with the pool warm for the next call.
async fn claimed_plain_attempt(fx: &TaskSendFixture) -> ClaimedAttempt {
    let route = route_of(fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _ = send_item(fx, &item).await;
    claim_one_of(fx, route).await
}

#[tokio::test]
async fn the_input_read_of_a_plain_attempt_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let warm = claimed_plain_attempt(&fx).await;
    let _warm = read_task_run_inputs(&fx.core, StatementLog::Off, &[TaskRunInputKey::of_claimed(&warm)])
        .await
        .expect("warm read");
    let attempt = claimed_plain_attempt(&fx).await;
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (count, read) = counted(
        &fx.core,
        read_task_run_inputs(&fx.core, StatementLog::Off, &[key]),
    )
    .await;
    assert!(read.expect("read").found.contains_key(&attempt.task_run_id));
    within("input read, plain", count, INPUT_READ_PLAIN);
}

#[tokio::test]
async fn the_begin_of_a_plain_attempt_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    for _ in 0..2 {
        let warm = claimed_plain_attempt(&fx).await;
        let read = read_task_run_inputs(&fx.core, StatementLog::Off, &[TaskRunInputKey::of_claimed(&warm)])
            .await
            .expect("read");
        let scope = read.found[&warm.task_run_id].deadline_scope;
        let _begun = begin_attempt_batch(
            &fx.core,
            StatementLog::Off,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&warm, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
    }
    let attempt = claimed_plain_attempt(&fx).await;
    let read = read_task_run_inputs(&fx.core, StatementLog::Off, &[TaskRunInputKey::of_claimed(&attempt)])
        .await
        .expect("read");
    let scope = read.found[&attempt.task_run_id].deadline_scope;
    let item = BeginAttemptItem::from_claimed(&attempt, scope);
    let (count, begun) = counted(
        &fx.core,
        begin_attempt_batch(
            &fx.core,
            StatementLog::Off,
            fx.ids.worker_id,
            &[item],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    within("begin, plain", count, BEGIN_PLAIN);
}

#[tokio::test]
async fn the_end_batch_of_one_item_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let mut counts = Vec::new();
    for _ in 0..2 {
        let attempt = claimed_plain_attempt(&fx).await;
        let read = read_task_run_inputs(&fx.core, StatementLog::Off, &[TaskRunInputKey::of_claimed(&attempt)])
            .await
            .expect("read");
        let scope = read.found[&attempt.task_run_id].deadline_scope;
        let _begun = begin_attempt_batch(
            &fx.core,
            StatementLog::Off,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&attempt, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
        let item = EndTaskRunItem {
            task_run_id: attempt.task_run_id,
            retention_class_id: attempt.retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(AttemptFence {
                task_run_id: attempt.task_run_id,
                claim_generation: attempt.claim_generation,
                worker_id: fx.ids.worker_id,
                attempt: attempt.attempt,
            }),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key_digest: None,
            key_digest_known: true,
            codec_root: Some(attempt.task_run_id),
            kind: EndTaskRunKind::Completed {
                result: Some(b"{}".to_vec()),
            },
        };
        let (count, ended) = counted(
            &fx.core,
            end_task_run_batch(
                &fx.core,
                StatementLog::Off,
                None,
                &[item],
                EndBatchOptions::default(),
                None,
            ),
        )
        .await;
        assert_eq!(ended.expect("end").results.len(), 1);
        counts.push(count);
    }
    within("end batch, one item", counts[1], END_BATCH_ONE_ITEM);
}

/// A client scope on the test database, as the app opens it.
async fn connect_plain(url: &str) -> Connected {
    let mut config = crate::core::PostgresConfig::from_database_url(url);
    config.pool_size = 4;
    config.max_overflow = 0;
    let inputs = crate::client::ConnectInputs::parse(config, crate::broker::PoolProfile::Producer)
        .expect("the settings of the test database parse");
    let connection = connect_process(&inputs, ClientFamily::Rust, ConnectingProcess::App)
    .await
    .expect("an app connects to the migrated test database");
    Connected::new(
        ConnectedScope::Client(Box::new(connection)),
        Arc::new(NoValueCodec),
        8,
    )
}

/// Runs `op` as the app does and gives the statements that it sent on the
/// main pool of `on`.
async fn counted_call<O: CoreOperation>(on: &Connected, op: O) -> (RoundTrips, O::Answer) {
    let pools = on.open_pools().expect("the pools of the client");
    let (count, answer) = counted(
        pools.main(),
        dispatch(on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production),
    )
    .await;
    (count, answer.expect("the call answers"))
}

fn named(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a name")
}

fn typed_task_wait(run: TaskRunId, definition: &str) -> WaitTaskRun {
    WaitTaskRun {
        run,
        expected: ExpectedDefinition::Named(named(definition)),
        max_wait: FIRST_READ_ONLY,
    }
}

#[tokio::test]
async fn a_typed_wait_on_a_live_run_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let warm = TaskRunId::new(send_item(&fx, &item).await);
    let _warm = counted_call(&on, typed_task_wait(warm, "plain_task")).await;
    let run = TaskRunId::new(send_item(&fx, &item).await);
    let (count, _) = counted_call(&on, typed_task_wait(run, "plain_task")).await;
    within("typed wait, live run", count, TYPED_WAIT_LIVE);
}

#[tokio::test]
async fn a_typed_wait_on_an_ended_run_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let warm = send_item(&fx, &item).await;
    let _ = fx.end_task_run_completed(warm, fx.period_14d_class).await;
    let _warm = counted_call(&on, typed_task_wait(TaskRunId::new(warm), "plain_task")).await;
    let run = send_item(&fx, &item).await;
    let _ = fx.end_task_run_completed(run, fx.period_14d_class).await;
    let (count, _) = counted_call(&on, typed_task_wait(TaskRunId::new(run), "plain_task")).await;
    within("typed wait, ended run", count, TYPED_WAIT_ENDED);
}

async fn graph_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(HarnessConfig::default()).await;
    h.register_builder("wf.main", 1, |_| {
        Ok(crate::workflow_engine::graph_runtime::GraphBlueprint {
            nodes: vec![crate::workflow_engine::graph_runtime::GraphNodeSpec::task(
                0,
                "only",
                crate::workflow_engine::graph_runtime::GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: crate::workflow_engine::graph_runtime::GraphEndRule::all_of(
                Some(0),
                vec![crate::workflow_engine::graph_runtime::GraphEdge::succeeded(0)],
            ),
        })
    });
    h
}

async fn start_item(h: &GraphTestHarness) -> Uuid {
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("prepare");
    match start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("start")
    .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other @ StartWorkflowItemOutcome::Replayed { .. } => panic!("expected Started: {other:?}"),
    }
}

#[tokio::test]
async fn a_workflow_start_stays_within_its_ceiling() {
    let h = graph_harness().await;
    let _warm = start_item(&h).await;
    let (count, _) = counted(&h.pool, start_item(&h)).await;
    within("workflow start", count, WORKFLOW_START);
    h.teardown().await;
}

fn wake_up_claim(h: &GraphTestHarness) -> ClaimWakeUpsRequest {
    ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: 1,
    }
}

#[tokio::test]
async fn a_wake_up_claim_and_begin_stay_within_their_ceilings() {
    let h = graph_harness().await;
    let _ = start_item(&h).await;
    let warm = claim_wake_ups(&h.pool, StatementLog::Off, &wake_up_claim(&h))
        .await
        .expect("warm claim");
    assert_eq!(warm.claimed.len(), 1);
    let _ = start_item(&h).await;
    let (claim_count, claimed) = counted(
        &h.pool,
        claim_wake_ups(&h.pool, StatementLog::Off, &wake_up_claim(&h)),
    )
    .await;
    let entry = claimed
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up due");
    within("wake-up claim", claim_count, WAKE_UP_CLAIM);
    let request = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    let (begin_count, begun) =
        counted(&h.pool, begin_wake_up(&h.pool, StatementLog::Off, &request)).await;
    assert!(matches!(
        begun.expect("begin"),
        BeginWakeUpOutcome::Begun(_)
    ));
    within("wake-up begin", begin_count, WAKE_UP_BEGIN);
    h.teardown().await;
}

fn typed_workflow_wait(run: Uuid) -> WaitWorkflowRun {
    WaitWorkflowRun {
        run: WorkflowRunId::new(run),
        expected: ExpectedDefinition::Named(named("wf.main")),
        max_wait: FIRST_READ_ONLY,
    }
}

#[tokio::test]
async fn a_typed_workflow_wait_on_a_live_run_stays_within_its_ceiling() {
    let h = graph_harness().await;
    let on = connect_plain(h.db.url()).await;
    let warm = start_item(&h).await;
    let _warm = counted_call(&on, typed_workflow_wait(warm)).await;
    let run = start_item(&h).await;
    let (count, _) = counted_call(&on, typed_workflow_wait(run)).await;
    within("typed workflow wait, live run", count, TYPED_WORKFLOW_WAIT_LIVE);
    h.teardown().await;
}

#[tokio::test]
async fn a_typed_workflow_wait_on_an_ended_run_stays_within_its_ceiling() {
    let mut h = graph_harness().await;
    h.on_task("t.a", |_| {
        crate::workflow_engine::port_tests::support::TaskHandlerOutcome::ok_json(&serde_json::json!(1))
    });
    let on = connect_plain(h.db.url()).await;
    let warm = start_item(&h).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let _warm = counted_call(&on, typed_workflow_wait(warm)).await;
    let run = start_item(&h).await;
    let _ = h.drive_until_quiescent(None, 20).await;
    let (count, _) = counted_call(&on, typed_workflow_wait(run)).await;
    within("typed workflow wait, ended run", count, TYPED_WORKFLOW_WAIT_ENDED);
    h.teardown().await;
}

/// The input read and the begin of a step attempt: a started graph whose
/// wake-up sent its step task.
async fn claimed_step_attempt(h: &GraphTestHarness) -> ClaimedAttempt {
    let _run = start_item(h).await;
    let _ = h.pump_one_wake_up(None).await.expect("the wake-up runs");
    let claimed = claim_attempts(
        &h.pool,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: h.ids.worker_id,
            routes: h.all_attempt_routes(),
            limit: 1,
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
        },
    )
    .await
    .expect("claim");
    claimed.claimed.into_iter().next().expect("a step attempt")
}

#[tokio::test]
async fn the_input_read_and_the_begin_of_a_step_attempt_stay_within_their_ceilings() {
    let h = graph_harness().await;
    for _ in 0..2 {
        let warm = claimed_step_attempt(&h).await;
        let read = read_task_run_inputs(&h.pool, StatementLog::Off, &[TaskRunInputKey::of_claimed(&warm)])
            .await
            .expect("read");
        let scope = read.found[&warm.task_run_id].deadline_scope;
        let _ = begin_attempt_batch(
            &h.pool,
            StatementLog::Off,
            h.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&warm, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
    }
    let attempt = claimed_step_attempt(&h).await;
    assert_eq!(attempt.origin, crate::broker::claims::ORIGIN_WORKFLOW_STEP);
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (read_count, read) = counted(
        &h.pool,
        read_task_run_inputs(&h.pool, StatementLog::Off, &[key]),
    )
    .await;
    let scope = read.expect("read").found[&attempt.task_run_id].deadline_scope;
    within("input read, step", read_count, INPUT_READ_STEP);
    let item = BeginAttemptItem::from_claimed(&attempt, scope);
    let (begin_count, begun) = counted(
        &h.pool,
        begin_attempt_batch(
            &h.pool,
            StatementLog::Off,
            h.ids.worker_id,
            &[item],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    within("begin, step", begin_count, BEGIN_STEP);
    h.teardown().await;
}
