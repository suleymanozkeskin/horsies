//! The hold of the worker coordinator on each claim, from the claim to the
//! end or the release of the attempt, on PostgreSQL 18.2:
//!
//! - a begin that committed and lost its reply gives its attempt to dispatch
//!   when it is sent again: in a claim turn, for the second group of a begin
//!   batch, and for a fresh-process confirmation;
//! - an attempt whose read or begin is refused does not hold back the attempts
//!   that were claimed with it, also when it waits for the lock of its workflow
//!   run, and a pass sends no more release after a failure that may clear;
//! - the release of a claim that did not begin counts once, with its reason;
//! - a claim turn writes no end: it gives the end of an attempt that no child
//!   runs back to its caller, so a lock that holds the write does not hold back
//!   the attempts that were claimed with it;
//! - the claim of the worker skips the run of each attempt that the worker
//!   holds, also of one that waits claimed for a seat;
//! - the recovery turn ends a begun attempt that the worker lost sight of, and
//!   no attempt that the worker holds or settled.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::cancel_router::LiveWakeUps;
use crate::worker::claim_pass::{
    begin_claimed_ahead, run_claim_and_begin_pass, AttemptConfirmation, BeginRoom, ClaimPassEnd,
    ClaimPassOutcome, ClaimPassScope, ClaimedAheadAttempt, ReadAttempt, RegisteredTaskBodies,
    RegisteredWorkflowVersions, UnbegunClaim,
};
use crate::worker::executor::slots::{OutcomeWriter, Settlement, WrittenEnd};
use crate::worker::held_claims::HeldClaims;
use crate::worker::held_ends::{
    test_held_ends, test_held_ends_watched, HeldEnds, HELD_ENDS_BYTE_BOUND,
};
use crate::worker::recovery::ReaperPassOptions;
use crate::worker::relay::AppOutboxRelays;
use crate::worker::worker::{
    AttemptConfirmationBegin, ConfirmationBeginError, EndBeforeLaunch, NoLaunchCause,
    WorkerClaimTurn, WorkerCoordinator, WorkerCoordinatorConfig,
};
use crate::worker_test_support::telemetry::{counted_series_of, WatchedTelemetry};
use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::config::bounded::PassBatchSize;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::AttemptLineage;
use perennial_core_model::core::value_codec::{CodecContext, CodecRoot, ValueCodec};
use perennial_core_store::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, ClaimedAttempt, ReplacedAttempt,
    SkippedTaskNameIds, WORKFLOW_RUN_ADVISORY_LOCK_NS,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::expiry_and_orphans::run_lease_expiry_pass;
use perennial_core_store::broker::pools::{
    open_pools_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::broker::terminalization::EndBatchOptions;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;
use perennial_core_telemetry::telemetry::registry::SampleValue;

mod lost_end_tests;

/// The state codes of the attempt queue that these tests read.
const WAITING: i16 = 1;
const CLAIMED: i16 = 2;
const BEGUN: i16 = 3;

/// The death span of the coordinators of these tests.
const DEATH_SPAN: Duration = Duration::from_secs(30);

/// The reply of an autocommit begin that began one attempt.
const ONE_BEGUN: &[u8] = b"UPDATE 1\0";

/// The isolated route of the `default` queue of the fixture.
fn default_route(fx: &TaskSendFixture) -> ClaimRouteInput {
    let queue_id = fx.ids.queues["default"];
    ClaimRouteInput {
        route_id: fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)],
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }
}

/// A coordinator of the fixture's worker for `plain_task` on the
/// [`default_route`], whose main pool is `main_pool`, for an app with no value
/// codec.
async fn coordinator_on(fx: &TaskSendFixture, main_pool: CorePool) -> WorkerCoordinator {
    coordinator_of(fx, main_pool, None, test_held_ends()).await
}

/// [`coordinator_on`] for an app whose value codec is `codec`, with the held end store
/// `held_ends`, which has the telemetry of the worker.
async fn coordinator_of(
    fx: &TaskSendFixture,
    main_pool: CorePool,
    codec: Option<Arc<dyn ValueCodec>>,
    held_ends: HeldEnds,
) -> WorkerCoordinator {
    WorkerCoordinator::new(
        Arc::new(main_pool),
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 1)),
        StatementLog::Off,
        codec,
        open_pools_for_test_url(fx.pool.url()),
        AppOutboxRelays::none(),
        WorkerCoordinatorConfig {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![default_route(fx)],
            isolated_routes: HashMap::new(),
            registered_bodies: RegisteredTaskBodies::from_ids([(
                fx.ids.task_names["plain_task"],
                ExecutionMode::Isolated,
            )]),
            wake_up_routes: Vec::new(),
            registered_workflow_versions: RegisteredWorkflowVersions::default(),
            segment_limits: HashMap::new(),
            wake_up_policy: None,
            claim_limit: ClaimLimit::from_constant(4),
            claim_lease: Duration::from_secs(60),
            max_claim_renew_age: Duration::from_secs(180),
            end_batch_flushers: NonZeroUsize::MIN,
            end_batch_queue_capacity: 64,
            end_batch_options: EndBatchOptions::default(),
            held_ends,
            owner_death_span: DEATH_SPAN,
            reaper_options: ReaperPassOptions::default(),
            live_wake_ups: LiveWakeUps::default(),
        },
    )
}

/// The coordinator of [`coordinator_on`] with its own pool to the database.
async fn direct_coordinator(fx: &TaskSendFixture) -> WorkerCoordinator {
    coordinator_on(fx, session_core_pool_for_test_url(fx.pool.url(), 2)).await
}

/// Sends one task `task_name` of `class`; returns its run.
async fn sent(pool: &CorePool, task_name: &str, class: i16) -> Uuid {
    sent_with(pool, task_name, class, &PrepareSendConfig::default()).await
}

/// [`sent`] by an app that sends with `config`.
async fn sent_with(
    pool: &CorePool,
    task_name: &str,
    class: i16,
    config: &PrepareSendConfig<'_>,
) -> Uuid {
    let item = TaskSendItem::new(task_name, class, b"{}".to_vec());
    let prepared = prepare_task_send(&item, config).expect("prepare");
    let answer = send_task(
        pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
    match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other @ SendItemOutcome::Replayed { .. } => panic!("expected Sent, got {other:?}"),
    }
}

async fn claim_turn(coordinator: &WorkerCoordinator, begin_room: BeginRoom) -> WorkerClaimTurn {
    coordinator
        .run_claim_turn(
            &CancellationToken::new(),
            NonZeroUsize::new(4).expect("4 is not zero"),
            begin_room,
        )
        .await
        .expect("the claim turn runs")
}

/// The runs that `turn` gives to dispatch.
fn dispatched(turn: &WorkerClaimTurn) -> Vec<Uuid> {
    turn.ready_to_dispatch
        .iter()
        .map(|dispatchable| dispatchable.attempt.task_run_id)
        .collect()
}

/// The runs whose claims `unbegun` gives back.
fn given_back(unbegun: &[UnbegunClaim]) -> Vec<Uuid> {
    unbegun
        .iter()
        .map(|claim| claim.claimed.task_run_id)
        .collect()
}

/// The runs of `attempts`.
fn runs_of(attempts: &[ClaimedAheadAttempt]) -> Vec<Uuid> {
    attempts
        .iter()
        .map(|attempt| attempt.read.claimed.task_run_id)
        .collect()
}

async fn entry_state(client: &tokio_postgres::Client, run: Uuid) -> i16 {
    client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry stays")
        .get(0)
}

/// A claim turn whose begin commits and loses its reply does not fail and does
/// not drop the attempt: the begin sent again gives it to dispatch.
#[tokio::test]
async fn a_claim_turn_whose_begin_loses_its_reply_begins_the_same_attempt_again() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let url = proxy.proxy_url_for(fx.pool.url());
    let coordinator = coordinator_on(&fx, session_core_pool_for_test_url(&url, 1)).await;
    let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(ONE_BEGUN));

    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;

    assert_eq!(proxy.fired().0, 1, "the begin lost its reply");
    assert_eq!(entry_state(&client, run).await, BEGUN);
    assert!(dispatched(&turn).is_empty());
    assert_eq!(runs_of(&turn.begin_unanswered), vec![run]);
    assert!(
        matches!(&turn.end, ClaimPassEnd::Failed(failure) if failure.retryable),
        "{:?}",
        turn.end
    );

    let again = coordinator
        .begin_claimed_ahead(turn.begin_unanswered, &CancellationToken::new())
        .await;
    assert_eq!(dispatched(&again), vec![run]);
    assert!(again.begin_unanswered.is_empty());
}

/// Asserts that `turn` gives the run `good` to dispatch, and gives back the
/// claim of the run `refused` alone, for a failure that no send can clear.
fn assert_only_the_refused_is_given_back(turn: &WorkerClaimTurn, good: Uuid, refused: Uuid) {
    assert_eq!(dispatched(turn), vec![good]);
    assert_eq!(given_back(&turn.unbegun), vec![refused]);
    assert_eq!(turn.unbegun[0].reason, ClaimReleaseReason::DatabaseRefused);
    assert!(
        matches!(&turn.end, ClaimPassEnd::Failed(failure) if !failure.retryable),
        "{:?}",
        turn.end
    );
}

/// No read can decode the stored row of one claimed run, which has one attempt:
/// it ends. The task that was claimed with it begins in the same turn.
#[tokio::test]
async fn a_run_whose_row_cannot_be_read_does_not_hold_back_the_tasks_claimed_with_it() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let coordinator = direct_coordinator(&fx).await;
    let unreadable = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let good = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    // allow a rerun epoch outside its CHECK
    perennial_core_store::test_support::broken_rows::lift_checks(
        &client,
        "perennial_task_runs",
        &["perennial_task_runs_rerun_pair"],
    )
    .await;
    let marked = client
        .execute(
            "UPDATE perennial.perennial_task_runs SET rerun_epoch = 0 WHERE id = $1",
            &[&unreadable],
        )
        .await
        .expect("store the rerun epoch");
    assert_eq!(marked, 1);

    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;

    assert_eq!(dispatched(&turn), vec![good]);
    assert!(turn.unbegun.is_empty());
    assert_eq!(turn.unreadable_task_run_ids, vec![unreadable]);
    assert_eq!(turn.end, ClaimPassEnd::Complete);
    assert_eq!(entry_state(&client, good).await, BEGUN);
    let ended_by: i16 = client
        .query_one(
            "SELECT ended_by FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&unreadable],
        )
        .await
        .expect("the unreadable run ended")
        .get(0);
    assert_eq!(
        ended_by,
        perennial_core_model::catalog::AttemptEndedBy::TaskRunRecordUnreadable.to_db_code()
    );
}

/// Refuses each begin of the attempt of `run` with the SQLSTATE `sqlstate`.
async fn refuse_the_begin_of(client: &tokio_postgres::Client, run: Uuid, sqlstate: &str) {
    client
        .batch_execute(&format!(
            "DROP FUNCTION IF EXISTS public.refuse_the_begin CASCADE; \
             CREATE FUNCTION public.refuse_the_begin() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'the begin is refused' USING ERRCODE = '{sqlstate}'; END $$; \
             CREATE TRIGGER refuse_one_begin BEFORE UPDATE ON perennial.perennial_attempt_queue \
             FOR EACH ROW WHEN (NEW.state = {BEGUN} AND NEW.task_run_id = '{run}') \
             EXECUTE FUNCTION public.refuse_the_begin()"
        ))
        .await
        .expect("refuse the begin of one attempt");
}

/// The database refuses the begin of one claimed attempt with `42501`, an
/// error that no resend can clear. The task whose begin was in the same batch
/// begins in the same turn.
#[tokio::test]
async fn an_attempt_whose_begin_is_refused_does_not_hold_back_the_tasks_claimed_with_it() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let coordinator = direct_coordinator(&fx).await;
    let refused = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let good = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    refuse_the_begin_of(&client, refused, "42501").await;

    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;

    assert_only_the_refused_is_given_back(&turn, good, refused);
    assert_eq!(entry_state(&client, good).await, BEGUN);
    assert_eq!(entry_state(&client, refused).await, CLAIMED);
}

/// Two claimed attempts have no body on the worker, and the release of the
/// first one loses its reply. The pass sends no second release, which could wait
/// as long for the same cause: it gives both claims back.
#[tokio::test]
async fn a_claim_pass_sends_no_more_release_after_a_failure_that_may_clear() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let pool = session_core_pool_for_test_url(&proxy.proxy_url_for(fx.pool.url()), 1);
    for _attempt in 0..2 {
        let _run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    }
    let request = ClaimAttemptsRequest {
        registration: registration_of(&pool, fx.ids.worker_id).await,
        routes: vec![default_route(&fx)],
        limit: ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let scope = ClaimPassScope {
        registered_bodies: &RegisteredTaskBodies::default(),
        codec: None,
        begin_room: BeginRoom::unbounded(),
        held_claims: &HeldClaims::default(),
    };
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"RELEASED"));

    let pass = run_claim_and_begin_pass(
        &pool,
        StatementLog::Off,
        &request,
        scope,
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("the claim commits");

    assert_eq!(proxy.fired().0, 1, "the first release lost its reply");
    assert!(pass
        .unbegun
        .iter()
        .all(|claim| claim.reason == ClaimReleaseReason::ClaimPassEndedEarly));
    let given_back = given_back(&pass.unbegun);
    assert_eq!(given_back.len(), 2, "{given_back:?}");
    assert_eq!(entry_state(&client, given_back[0]).await, WAITING);
    assert_eq!(entry_state(&client, given_back[1]).await, CLAIMED);
    pool.close();
}

/// The writer counts a release under the reason of its claim when the database
/// confirmed it. A second release of the same claim finds no claim and counts
/// nothing.
#[tokio::test]
async fn a_release_of_a_claim_that_did_not_begin_counts_once_with_its_reason() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let coordinator = direct_coordinator(&fx).await;
    refuse_the_begin_of(&client, run, "42501").await;
    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;
    let [unbegun] = turn.unbegun.as_slice() else {
        panic!("the turn gives back one claim: {:?}", turn.unbegun);
    };
    let watched = WatchedTelemetry::new();
    let writer = OutcomeWriter::new(
        Arc::new(session_core_pool_for_test_url(fx.pool.url(), 1)),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        open_pools_for_test_url(fx.pool.url()),
        test_held_ends_watched(
            NonZeroUsize::MIN,
            ByteSize::from_bytes(4_096),
            watched.telemetry.clone(),
        ),
    );
    let release = || writer.release_unreached(&unbegun.claimed, unbegun.due, unbegun.reason);

    let (first, second) = (release().await, release().await);

    assert_eq!(first, Settlement::Written(WrittenEnd::ClaimReleased));
    assert_eq!(second, Settlement::NotHeld);
    assert_eq!(entry_state(&client, run).await, WAITING);
    assert_eq!(
        counted_series_of(&watched.registry, MetricId::TaskClaimsReleased),
        vec![(vec!["database_refused".to_owned()], SampleValue::Counter(1))]
    );
}

/// The claimed attempts of the graph test harness's worker, as a claim pass
/// holds them before their begin.
async fn claimed_of(h: &GraphTestHarness, held_claims: &HeldClaims) -> Vec<ClaimedAheadAttempt> {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_attempt_routes(),
        limit: ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    claim_attempts(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim the attempts")
        .claimed
        .into_iter()
        .map(|claimed| ClaimedAheadAttempt {
            read: read_of(claimed, held_claims),
            input: b"{}".to_vec(),
        })
        .collect()
}

/// The read of `claimed` before its begin, held in `held_claims`.
fn read_of(claimed: ClaimedAttempt, held_claims: &HeldClaims) -> ReadAttempt {
    ReadAttempt {
        hold: held_claims.hold(claimed.task_run_id, claimed.claim_generation),
        options_id: 0,
        options_encoded: Vec::new(),
        max_attempts: 3,
        deadline_scope: None,
        trace_id: None,
        trace_carrier: None,
        rerun_root_task_run_id: None,
        lineage: AttemptLineage::of_plain_send(),
        tree_root: CodecRoot::task_run(claimed.task_run_id),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        step_seq: None,
        replaced_attempt: ReplacedAttempt::FirstAttempt,
        claimed,
    }
}

/// A begin batch of a plain task and of a graph step begins in two
/// transactions. The second one commits and loses its reply: the plain task
/// goes to dispatch, and the step goes to dispatch when its begin is sent
/// again.
#[tokio::test]
async fn a_step_whose_begin_loses_its_reply_after_the_other_tasks_began_is_begun_again() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only_step",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let _run = h.start_graph("wf.main", 1, b"{}").await;
    let _step_sent = h.pump_one_wake_up(None).await.expect("a wake-up is due");
    let plain = sent(&h.pool, "t.echo", h.task_class_id).await;
    let held_claims = HeldClaims::default();
    let claimed = claimed_of(&h, &held_claims).await;
    let step = claimed
        .iter()
        .map(|attempt| attempt.read.claimed.task_run_id)
        .find(|run| *run != plain)
        .expect("the step is claimed");
    assert_eq!(claimed.len(), 2);
    let proxy = TaskFaultProxy::start_for_url(h.db.url()).await;
    let pool = session_core_pool_for_test_url(&proxy.proxy_url_for(h.db.url()), 1);
    // The first checkout of a pool commits a transaction of its own.
    let opened = pool
        .checkout_before(CheckoutClass::Batch, pool.worker_parent_work_deadline())
        .await
        .expect("open the proxied connection");
    drop(opened);
    // The begin of the plain task is in autocommit and sends no COMMIT.
    proxy.arm(WireFaultRule::ResetOnNextCommitReply);

    let begin = |attempts: Vec<ClaimedAheadAttempt>| {
        let (pool, worker_id) = (&pool, h.ids.worker_id);
        async move {
            begin_claimed_ahead(
                pool,
                StatementLog::Off,
                worker_id,
                attempts,
                NoticeDrain::LeaveInOutbox,
                &CancellationToken::new(),
            )
            .await
        }
    };
    let first = begin(claimed).await;

    assert_eq!(proxy.fired().0, 1, "the begin of the step lost its reply");
    assert_eq!(entry_state(h.db.client(), step).await, BEGUN);
    let begun: Vec<Uuid> = first
        .ready_to_dispatch
        .iter()
        .map(|begun| begun.attempt.task_run_id)
        .collect();
    assert_eq!(begun, vec![plain]);
    assert_eq!(runs_of(&first.begin_unanswered), vec![step]);

    let again = begin(first.begin_unanswered).await;
    let begun: Vec<Uuid> = again
        .ready_to_dispatch
        .iter()
        .map(|begun| begun.attempt.task_run_id)
        .collect();
    assert_eq!(begun, vec![step]);
    drop(proxy);
    pool.close();
    h.teardown().await;
}

/// How long the sessions of a test wait for a lock.
const LOCK_WAIT: Duration = Duration::from_secs(2);

/// Ends each lock wait of the later sessions of the database after
/// [`LOCK_WAIT`].
async fn bound_the_lock_waits(client: &tokio_postgres::Client) {
    client
        .batch_execute(&format!(
            "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET lock_timeout = {}', \
             current_database()); END $$",
            LOCK_WAIT.as_millis()
        ))
        .await
        .expect("bound the lock waits");
}

/// A session that holds the lock of the workflow run `run` until it is dropped.
async fn session_that_locks(url: &str, run: Uuid) -> tokio_postgres::Client {
    let session = perennial_core_store::test_support::connect(url).await;
    session.batch_execute("BEGIN").await.expect("begin");
    let _locked = session
        .query_one(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&WORKFLOW_RUN_ADVISORY_LOCK_NS, &run],
        )
        .await
        .expect("lock the workflow run");
    session
}

/// Two parallel steps, both of the task `t.a`.
fn two_steps() -> GraphBlueprint {
    let step = |step_seq: i32, node_id: &str| {
        GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new("t.a"), vec![])
    };
    GraphBlueprint {
        nodes: vec![step(1, "left"), step(2, "right")],
        end: GraphEndRule::all_of(
            Some(1),
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
    }
}

/// Another session holds the lock of one workflow run for longer than a begin
/// waits. The two steps of that run are given back, and the steps of the other
/// run, which were claimed with them, begin. The pass waits for the lock two
/// times and not once for each step: in the begin of all four, and in the begin
/// of one step of the locked run.
#[tokio::test]
async fn a_locked_workflow_run_holds_back_only_its_own_steps() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| Ok(two_steps()));
    let locked = h.start_graph("wf.main", 1, b"{}").await;
    let free = h.start_graph("wf.main", 1, b"{}").await;
    for _run in [locked, free] {
        let _steps_sent = h.pump_one_wake_up(None).await.expect("a wake-up is due");
    }
    let claimed = claimed_of(&h, &HeldClaims::default()).await;
    let steps_of = |run: Uuid| -> Vec<Uuid> {
        claimed
            .iter()
            .filter(|attempt| attempt.read.claimed.workflow_run_id == Some(run))
            .map(|attempt| attempt.read.claimed.task_run_id)
            .collect()
    };
    let (steps_of_locked, steps_of_free) = (steps_of(locked), steps_of(free));
    assert_eq!((steps_of_locked.len(), steps_of_free.len()), (2, 2));
    bound_the_lock_waits(h.db.client()).await;
    let pool = session_core_pool_for_test_url(h.db.url(), 1);
    let holder = session_that_locks(h.db.url(), locked).await;

    let sent = Instant::now();
    let pass: ClaimPassOutcome = begin_claimed_ahead(
        &pool,
        StatementLog::Off,
        h.ids.worker_id,
        claimed,
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await;
    let waited = sent.elapsed();

    let begun: Vec<Uuid> = pass
        .ready_to_dispatch
        .iter()
        .map(|begun| begun.attempt.task_run_id)
        .collect();
    assert_eq!(begun, steps_of_free);
    assert_eq!(given_back(&pass.unbegun), steps_of_locked);
    assert!(pass.begin_unanswered.is_empty());
    assert!(
        waited < LOCK_WAIT * 3,
        "each step of the locked run waited for the lock: {waited:?}"
    );
    drop(holder);
    pool.close();
    h.teardown().await;
}

/// Claims `run` with `coordinator` and gives it as a fresh-process
/// confirmation, not begun.
async fn claimed_confirmation(coordinator: &WorkerCoordinator, run: Uuid) -> AttemptConfirmation {
    let held = claim_turn(coordinator, BeginRoom::for_direct_modes(0, 0, 0)).await;
    assert_eq!(runs_of(&held.claimed_ahead), vec![run]);
    let mut read = held.claimed_ahead[0].read.clone();
    read.replaced_attempt = ReplacedAttempt::Ended {
        seat_end: SeatEndCode::LostInReusedChildProcess,
    };
    AttemptConfirmation {
        read,
        input: "{}".to_owned(),
    }
}

/// The time for a begin that ends at its first refusal. The resend rule would
/// send it again for the self-stop bound of 120 s.
const FIRST_REFUSAL_BOUND: Duration = Duration::from_secs(20);

/// The server refuses the begin of a fresh-process confirmation, for a cause that may
/// clear or with a code that a value of the row gives. The begin is not sent again while
/// its child waits, so a lock of one workflow run cannot bring the worker to its self-stop
/// bound. The begin is alone, so nothing is counted for the run, which has one attempt: the
/// metric shows the refusal, with its SQLSTATE.
#[tokio::test]
async fn a_confirmation_whose_begin_is_refused_is_not_sent_again_and_counts_nothing() {
    for sqlstate in ["55P03", "23514"] {
        let fx = TaskSendFixture::new().await;
        let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
        let watched = WatchedTelemetry::new();
        let coordinator = coordinator_of(
            &fx,
            session_core_pool_for_test_url(fx.pool.url(), 2),
            None,
            test_held_ends_watched(
                NonZeroUsize::MIN,
                HELD_ENDS_BYTE_BOUND,
                watched.telemetry.clone(),
            ),
        )
        .await;
        let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
        let confirmation = claimed_confirmation(&coordinator, run).await;
        refuse_the_begin_of(&client, run, sqlstate).await;

        let begun = tokio::time::timeout(
            FIRST_REFUSAL_BOUND,
            coordinator.begin_attempt_confirmation(&confirmation.read),
        )
        .await
        .expect("the begin ends at its first refusal");

        assert!(
            matches!(&begun, Err(ConfirmationBeginError::Refused { .. })),
            "{sqlstate}: {begun:?}"
        );
        assert_eq!(entry_state(&client, run).await, CLAIMED, "{sqlstate}");
        let failed_begins: i16 = client
            .query_one(
                "SELECT failed_begins FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the count")
            .get(0);
        assert_eq!(failed_begins, 0, "{sqlstate}");
        assert_eq!(
            watched.counted_series(MetricId::TaskBeginsRefused),
            vec![(vec![sqlstate.to_owned()], SampleValue::Counter(1))]
        );
    }
}

/// The begin of a fresh-process confirmation that commits and loses its reply
/// is sent again on the same ready child, and begins the attempt.
#[tokio::test]
async fn a_confirmation_whose_begin_loses_its_reply_begins_on_its_fresh_child() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let proxy = TaskFaultProxy::start_for_url(fx.pool.url()).await;
    let url = proxy.proxy_url_for(fx.pool.url());
    let coordinator = coordinator_on(&fx, session_core_pool_for_test_url(&url, 1)).await;
    let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let confirmation = claimed_confirmation(&coordinator, run).await;
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(ONE_BEGUN));

    let begun = coordinator
        .begin_attempt_confirmation(&confirmation.read)
        .await;

    assert_eq!(proxy.fired().0, 1, "the begin lost its reply");
    assert_eq!(entry_state(&client, run).await, BEGUN);
    assert!(
        matches!(&begun, Ok(AttemptConfirmationBegin::Begun(attempt)) if attempt.task_run_id == run),
        "{begun:?}"
    );
}

/// The worker holds an attempt that waits claimed for a seat. Its lease ends,
/// and the expiry pass gives the attempt back to the queue. The claim of the
/// worker does not take the run a second time while it holds the first claim,
/// and takes it once that claim is forgotten.
#[tokio::test]
async fn a_claim_skips_the_run_of_an_attempt_that_the_worker_holds_for_a_seat() {
    let no_free_seat = BeginRoom::for_direct_modes(0, 0, 0);
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let coordinator = direct_coordinator(&fx).await;
    let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let held = claim_turn(&coordinator, no_free_seat).await;
    assert_eq!(runs_of(&held.claimed_ahead), vec![run]);
    assert_eq!(entry_state(&client, run).await, CLAIMED);
    let lease_ended = sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET claimed_at = perennial.perennial_now() - interval '10 seconds', \
             lease_until = perennial.perennial_now() - interval '1 second' \
         WHERE task_run_id = $1",
    )
    .bind(run)
    .execute(&fx.pool)
    .await
    .expect("end the lease")
    .rows_affected();
    assert_eq!(lease_ended, 1);
    let returned = run_lease_expiry_pass(
        &fx.core,
        StatementLog::Off,
        PassBatchSize::from_constant(64),
    )
    .await
    .expect("the lease expiry pass");
    assert_eq!(returned, 1);
    assert_eq!(entry_state(&client, run).await, WAITING);

    let second = claim_turn(&coordinator, no_free_seat).await;

    assert!(
        second.claimed_ahead.is_empty(),
        "the worker took the run a second time: {:?}",
        second.claimed_ahead
    );
    drop(held);
    let third = claim_turn(&coordinator, no_free_seat).await;
    assert_eq!(runs_of(&third.claimed_ahead), vec![run]);
}

/// The codec of an app whose key was erased: it reads none of its values.
struct ErasedKeyCodec;

impl ValueCodec for ErasedKeyCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        None
    }
}

/// The time in which a claim turn ends whose own statements wait for no lock:
/// below the bound of one send of an end.
const TURN_WITHOUT_A_WAIT: Duration = Duration::from_secs(5);

/// The input of one claimed task was erased, so the worker owes its end, and a
/// lock on the table of the ends holds each write of one. The task that was
/// claimed with it goes to dispatch at once, and the end is written once the
/// lock is gone.
#[tokio::test]
async fn an_end_before_launch_that_waits_for_a_lock_holds_back_no_task_claimed_with_it() {
    let fx = TaskSendFixture::new().await;
    registered_code(&fx, BuiltInCode::StoredInputUnreadable).await;
    let class = fx.period_14d_class;
    let coordinator = coordinator_of(
        &fx,
        session_core_pool_for_test_url(fx.pool.url(), 2),
        Some(Arc::new(ErasedKeyCodec)),
        test_held_ends(),
    )
    .await;
    let encoding = PrepareSendConfig::default().with_codec(&ErasedKeyCodec);
    let erased = sent_with(&fx.core, "plain_task", class, &encoding).await;
    let readable = sent(&fx.core, "plain_task", class).await;
    let holder = perennial_core_store::test_support::connect(fx.pool.url()).await;
    holder
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_task_run_ends IN SHARE MODE")
        .await
        .expect("lock the table of the ends");

    let turn = tokio::time::timeout(
        TURN_WITHOUT_A_WAIT,
        claim_turn(&coordinator, BeginRoom::unbounded()),
    )
    .await
    .expect("the claim turn waits for no write of an end");

    assert_eq!(dispatched(&turn), vec![readable]);
    let [EndBeforeLaunch { attempt, cause }] = turn.ends_before_launch.as_slice() else {
        panic!(
            "one attempt reaches no child: {:?}",
            turn.ends_before_launch
        );
    };
    assert_eq!(
        (attempt.task_run_id, *cause),
        (erased, NoLaunchCause::InputErased)
    );
    assert_eq!(end_of(&fx, erased).await, None, "the turn wrote the end");
    holder.batch_execute("ROLLBACK").await.expect("unlock");
    let _written = coordinator
        .settle_before_launch(&turn.ends_before_launch[0])
        .await
        .expect("write the end");
    assert_eq!(
        end_of(&fx, erased).await,
        Some((
            RunEndKind::Failed.to_db_code(),
            BuiltInCode::StoredInputUnreadable.as_str().to_owned(),
            AttemptEndedBy::Worker.to_db_code(),
            SeatEndCode::StoredInputUnreadable.to_db_code(),
        ))
    );
}

/// The outcome, the error code, the ender and the seat end of the end of `run`.
async fn end_of(fx: &TaskSendFixture, run: Uuid) -> Option<(i16, String, i16, i16)> {
    sql::query_as(
        "SELECT e.outcome, c.code, e.ended_by, e.ended_how \
         FROM perennial.perennial_task_run_ends e \
         JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1",
    )
    .bind(run)
    .fetch_optional(&fx.pool)
    .await
    .expect("read the end")
}

/// Registers the built-in error code `code` in the database of the fixture,
/// which has no worker that registers them.
async fn registered_code(fx: &TaskSendFixture, code: BuiltInCode) {
    registered_code_as(fx, 7300, code).await;
}

/// [`registered_code`] with the id `error_code_id`.
async fn registered_code_as(fx: &TaskSendFixture, error_code_id: i32, code: BuiltInCode) {
    let _registered = sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
    )
    .bind(error_code_id)
    .bind(code.as_str())
    .execute(&fx.pool)
    .await
    .expect("seed the error code");
}

/// The recovery turn ends a begun attempt that the worker lost sight of, once
/// the death span passed since. It does not touch the attempt while a part of
/// the worker holds it, however long that is, and not before the span.
#[tokio::test]
async fn a_begun_attempt_that_the_worker_lost_sight_of_ends_as_lost_after_the_death_span() {
    let fx = TaskSendFixture::new().await;
    registered_code(&fx, BuiltInCode::AttemptLostWithWorker).await;
    let coordinator = direct_coordinator(&fx).await;
    let run = sent(&fx.core, "plain_task", fx.period_14d_class).await;
    let turn = claim_turn(&coordinator, BeginRoom::unbounded()).await;
    assert_eq!(dispatched(&turn), vec![run]);
    let end_unsettled = |now: Instant| {
        let coordinator = &coordinator;
        async move {
            coordinator
                .end_unsettled_attempts(now)
                .await
                .expect("the turn runs")
        }
    };

    assert_eq!(end_unsettled(Instant::now() + DEATH_SPAN * 10).await, 0);
    assert_eq!(end_of(&fx, run).await, None, "the worker holds the attempt");
    drop(turn);
    let lost_sight = Instant::now();
    assert_eq!(end_unsettled(lost_sight).await, 0);
    assert_eq!(end_of(&fx, run).await, None, "the death span did not pass");

    assert_eq!(end_unsettled(lost_sight + DEATH_SPAN).await, 1);
    assert_eq!(
        end_of(&fx, run).await,
        Some((
            RunEndKind::Failed.to_db_code(),
            BuiltInCode::AttemptLostWithWorker.as_str().to_owned(),
            AttemptEndedBy::Recovery.to_db_code(),
            SeatEndCode::WorkerLost.to_db_code(),
        ))
    );
    assert_eq!(end_unsettled(lost_sight + DEATH_SPAN * 2).await, 0);
}
