//! Wake-up fault tests against live PostgreSQL with wire-level faults: a lost
//! commit reply, a connection cut before `COMMIT`, and a silent peer at
//! `COMMIT` (the shared proxy of the task-path fault tests). Each fault meets
//! one write of the workflow engine: the begin of a wake-up, a frontier
//! commit of a durable function, the reply of a durable function to a
//! signal, the end of a durable function run with its run hook start, and the
//! relay's apply of a held workflow start. After
//! each fault the same call runs again on a healthy connection, and the
//! write exists exactly once: a committed write is found, a rolled-back one
//! is made. A wake-up end that the worker writes while its database is cut
//! off is held and sent again until the database answers, or until it was
//! held for the self-stop bound, which stops the worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::worker::end_write_span::{write_held_wake_up_end, HeldStatementWrite};
use crate::worker::held_ends::{test_held_ends_on, ClaimGate, EndSubject};
use crate::worker::liveness::{EndPathStop, EndPathStopSeen, LivenessState};
use crate::worker::reconnect_flush::LockRegains;
use crate::worker::relay::relay_same_db_commands;
use perennial_core_db::db::{CheckoutClass, CorePool, IsolationLevel, TypedStatement};
use perennial_core_durable::durable::waits::{
    ReceivedSignal, SignalArrival, WaitFirstAnswer, WaitMember, WaitUntil,
};
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, yield_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest, YieldWakeUpRequest,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec, WorkflowForm};
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    call_answer_perennial, start_in_caller_tx, AppliedCommandOutcome, CallAnswerOutcome,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url_with_timeout;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, wait_for_reply, ReplyWaitAnswer, SentSignalRef, SignalDedup,
    SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// A durable function with no hooks.
const PLAIN: &str = "dur.fault";
/// A durable function whose run end starts one run hook task run.
const HOOKED: &str = "dur.fault_hooked";
/// The task that the run hook of [`HOOKED`] starts.
const HOOK_TASK: &str = "t.echo";
/// A durable function that replies to the signal [`ASK`].
const REPLIER: &str = "dur.fault_replier";
/// The signal of [`REPLIER`], and the signals of it that a run buffers.
const ASK: &str = "ask";
const ASK_BUFFER: i32 = 4;
/// The reply of [`REPLIER`].
const REPLY: &[u8] = b"\"pong\"";
/// The time bound of a wait of [`REPLIER`] for [`ASK`].
const ASK_WAIT_BOUND: Duration = Duration::from_secs(3_600);
/// The bound of a caller's read of a stored reply.
const REPLY_READ_BOUND: Duration = Duration::from_secs(5);

/// The caller deadline of the proxied pool: a call that meets a silent peer
/// ends at this bound.
const SILENT_PEER_CALL_BOUND_SECONDS: u32 = 2;

/// Connections of the proxied pool: a wake-up's own connection and the one
/// of its frontier calls.
const PROXIED_POOL_CONNECTIONS: u32 = 2;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("wake_up_fault_tests_checkout", "SELECT 1", &[]);

/// One wire fault at a `COMMIT`.
#[derive(Debug, Clone, Copy)]
enum WireFault {
    /// PostgreSQL commits; the reply never reaches the client.
    LostCommitReply,
    /// The connection is cut before the `COMMIT` reaches PostgreSQL.
    CutBeforeCommit,
    /// The `COMMIT` meets a silent peer until the client's deadline.
    SilentPeerAtCommit,
}

/// What the server did with the transaction that met the fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerOutcome {
    Committed,
    RolledBack,
}

impl WireFault {
    const ALL: [Self; 3] = [
        Self::LostCommitReply,
        Self::CutBeforeCommit,
        Self::SilentPeerAtCommit,
    ];

    const fn rule(self) -> WireFaultRule {
        match self {
            Self::LostCommitReply => WireFaultRule::ResetOnNextCommitReply,
            Self::CutBeforeCommit => WireFaultRule::ResetBeforeNextCommitSend,
            Self::SilentPeerAtCommit => WireFaultRule::SilentFromNextCommitSend,
        }
    }

    /// The rule of this fault for a statement in autocommit, as the begin of a
    /// wake-up is: it commits when it completes, so the commit has no message
    /// of its own. The reply that holds the begin status `BEGUN` is the reply
    /// that is lost.
    const fn autocommit_rule(self) -> WireFaultRule {
        match self {
            Self::LostCommitReply => WireFaultRule::ResetOnNextReplyContaining(b"BEGUN"),
            Self::CutBeforeCommit => WireFaultRule::ResetBeforeNextMessage,
            Self::SilentPeerAtCommit => WireFaultRule::SilentFromNextMessage,
        }
    }

    const fn server_outcome(self) -> ServerOutcome {
        match self {
            Self::LostCommitReply => ServerOutcome::Committed,
            Self::CutBeforeCommit | Self::SilentPeerAtCommit => ServerOutcome::RolledBack,
        }
    }
}

/// The proxy and a pool whose connections go through it.
struct Proxied {
    proxy: Arc<TaskFaultProxy>,
    pool: Arc<CorePool>,
}

impl Proxied {
    /// Opens every connection of the pool before a fault is armed: a new
    /// connection's own setup transaction never meets the fault, so the
    /// armed `COMMIT` is the one of the write under test.
    async fn warm(&self) {
        let deadline = self.pool.caller_work_deadline();
        let mut open = Vec::new();
        for _connection in 0..PROXIED_POOL_CONNECTIONS {
            open.push(
                self.pool
                    .checkout_before(CheckoutClass::Batch, deadline)
                    .await
                    .expect("open a proxied connection"),
            );
        }
        drop(open);
    }
}

async fn proxied(h: &GraphTestHarness) -> Proxied {
    let proxy = Arc::new(TaskFaultProxy::start_for_url(h.db.url()).await);
    let pool = session_core_pool_for_test_url_with_timeout(
        &proxy.proxy_url_for(h.db.url()),
        PROXIED_POOL_CONNECTIONS,
        SILENT_PEER_CALL_BOUND_SECONDS,
    );
    Proxied {
        proxy,
        pool: Arc::new(pool),
    }
}

async fn fixture() -> GraphTestHarness {
    let durable = |name: &str| WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    };
    let hook = HookTargetSpec::Task {
        task_name: HOOK_TASK.to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    };
    let cfg = HarnessConfig::default()
        .with_workflow(durable(PLAIN))
        .with_workflow(durable(HOOKED).with_run_hook(hook))
        .with_workflow(durable(REPLIER).with_signal(ASK, ASK_BUFFER));
    GraphTestHarness::new(cfg).await
}

/// Claims the one due wake-up of `workflow` on the direct pool.
async fn claim_one(h: &GraphTestHarness, workflow: &str) -> BeginWakeUpRequest {
    let version = h.ids.workflow_versions[&(workflow.to_owned(), 1)];
    let routes = h
        .all_wake_up_routes()
        .into_iter()
        .filter(|route| route.workflow_version_id == version)
        .collect();
    let claimed = claim_wake_ups(
        &h.pool,
        StatementLog::Off,
        &ClaimWakeUpsRequest {
            registration: registration_of(&h.pool, h.ids.worker_id).await,
            routes,
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim")
    .claimed
    .into_iter()
    .next()
    .unwrap_or_else(|| panic!("no wake-up of {workflow} is due"));
    BeginWakeUpRequest {
        workflow_run_id: claimed.workflow_run_id,
        retention_class_id: claimed.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: claimed.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    }
}

async fn begin_on_direct_pool(h: &GraphTestHarness, workflow: &str) -> BegunWakeUp {
    let request = claim_one(h, workflow).await;
    match begin_wake_up(&h.pool, StatementLog::Off, &request)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) => begun,
        other @ (BeginWakeUpOutcome::AlreadyBegun(_)
        | BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("expected a begin, got {other:?}"),
    }
}

async fn count(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(sql, &[&run])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
}

/// Records the time (one frontier commit), then completes.
fn records_the_time_then_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// Arms `fault` on the proxy for the next commit, which is the frontier
/// commit of the recorded time.
fn faults_the_time_record(
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFault,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let proxy = Arc::clone(proxy);
    move |ctx| {
        Box::pin(async move {
            proxy.arm(fault.rule());
            let _now = ctx.now().await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// Arms `fault` on the proxy for the next commit, which is the commit of the
/// run's end.
fn faults_the_end(
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFault,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let proxy = Arc::clone(proxy);
    move |_ctx| {
        Box::pin(async move {
            proxy.arm(fault.rule());
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

const WAKE_UP_RECORDS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1";
const STEPS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1";
const COMPLETED: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1 AND state = 7";
const RUN_HOOK_TASK_RUNS: &str =
    "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin = 6";

#[tokio::test]
async fn a_lost_reply_a_cut_and_a_silent_peer_at_the_begin_of_a_wake_up_begin_it_once() {
    let h = fixture().await;
    let p = proxied(&h).await;
    for fault in WireFault::ALL {
        let run = h.start_graph(PLAIN, 1, b"{}").await;
        let request = claim_one(&h, PLAIN).await;
        p.warm().await;
        p.proxy.arm(fault.autocommit_rule());
        let faulted = begin_wake_up(&p.pool, StatementLog::Off, &request).await;
        assert!(
            faulted.is_err(),
            "{fault:?}: the begin answered {faulted:?}"
        );
        let again = begin_wake_up(&h.pool, StatementLog::Off, &request)
            .await
            .expect("the begin on a healthy connection");
        let begun = match (fault.server_outcome(), again) {
            (ServerOutcome::Committed, BeginWakeUpOutcome::AlreadyBegun(begun))
            | (ServerOutcome::RolledBack, BeginWakeUpOutcome::Begun(begun)) => begun,
            (outcome, other) => panic!("{fault:?} ({outcome:?}): the begin again gave {other:?}"),
        };
        let report = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            completes,
        )
        .await
        .expect("the wake-up");
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
            "{fault:?}: {:?}",
            report.outcome
        );
        assert_eq!(count(&h, WAKE_UP_RECORDS, run).await, 1, "{fault:?}");
    }
    assert_eq!(p.proxy.fired(), (1, 1, 1));
    p.pool.close();
    h.teardown().await;
}

#[tokio::test]
async fn a_lost_reply_a_cut_and_a_silent_peer_at_a_frontier_commit_record_the_step_once() {
    let h = fixture().await;
    let p = proxied(&h).await;
    for fault in WireFault::ALL {
        let run = h.start_graph(PLAIN, 1, b"{}").await;
        let begun = begin_on_direct_pool(&h, PLAIN).await;
        p.warm().await;
        let faulted = run_durable_wake_up(
            Arc::clone(&p.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            faults_the_time_record(&p.proxy, fault),
        )
        .await;
        assert!(
            faulted.is_err(),
            "{fault:?}: the wake-up answered {faulted:?}"
        );
        let expected_before = match fault.server_outcome() {
            ServerOutcome::Committed => 1,
            ServerOutcome::RolledBack => 0,
        };
        assert_eq!(count(&h, STEPS, run).await, expected_before, "{fault:?}");
        let again = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            records_the_time_then_completes,
        )
        .await
        .expect("the same wake-up on a healthy connection");
        assert!(
            matches!(again.outcome, DurableTurnOutcome::Completed { .. }),
            "{fault:?}: {:?}",
            again.outcome
        );
        assert_eq!(
            count(&h, STEPS, run).await,
            1,
            "{fault:?}: one recorded time"
        );
        assert_eq!(count(&h, COMPLETED, run).await, 1, "{fault:?}");
    }
    assert_eq!(p.proxy.fired(), (1, 1, 1));
    p.pool.close();
    h.teardown().await;
}

#[tokio::test]
async fn a_lost_reply_a_cut_and_a_silent_peer_at_the_end_of_a_durable_run_end_it_and_start_its_hook_once(
) {
    let h = fixture().await;
    let p = proxied(&h).await;
    for fault in WireFault::ALL {
        let run = h.start_graph(HOOKED, 1, b"{}").await;
        let begun = begin_on_direct_pool(&h, HOOKED).await;
        p.warm().await;
        let faulted = run_durable_wake_up(
            Arc::clone(&p.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            faults_the_end(&p.proxy, fault),
        )
        .await;
        assert!(
            faulted.is_err(),
            "{fault:?}: the wake-up answered {faulted:?}"
        );
        let ended_before = match fault.server_outcome() {
            ServerOutcome::Committed => 1,
            ServerOutcome::RolledBack => 0,
        };
        assert_eq!(count(&h, COMPLETED, run).await, ended_before, "{fault:?}");
        assert_eq!(
            count(&h, RUN_HOOK_TASK_RUNS, run).await,
            ended_before,
            "{fault:?}"
        );
        let again = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(h.db.url()),
            completes,
        )
        .await;
        assert!(again.is_ok(), "{fault:?}: {again:?}");
        assert_eq!(count(&h, COMPLETED, run).await, 1, "{fault:?}");
        assert_eq!(
            count(&h, RUN_HOOK_TASK_RUNS, run).await,
            1,
            "{fault:?}: one hook run"
        );
    }
    assert_eq!(p.proxy.fired(), (1, 1, 1));
    p.pool.close();
    h.teardown().await;
}

/// Holds one workflow start in a committed caller transaction; returns the
/// call and the run id that its apply makes.
async fn held_start(
    h: &GraphTestHarness,
    database: &AppDatabaseName,
) -> (
    perennial_core_store::broker::outbox::DeferredCallRecord,
    Uuid,
) {
    let item = WorkflowStartItem::new(PLAIN, Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared = prepare_workflow_start(&item, &Default::default()).expect("a start");
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = start_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        database.clone(),
        &prepared,
        deadline,
    )
    .await
    .expect("the held start");
    tx.commit(deadline).await.expect("the caller's commit");
    (held.call, prepared.workflow_run_id)
}

/// Waits until no session holds a held call locked. After a cut connection the
/// server rolls its transaction back a moment later, and a relay pass in that
/// moment skips the locked call: the next pass applies it.
async fn until_the_held_calls_are_free(h: &GraphTestHarness) {
    h.db.client()
        .query(
            "SELECT command_id FROM perennial.perennial_caller_commands FOR UPDATE",
            &[],
        )
        .await
        .expect("lock each held call, and let it go at once");
}

#[tokio::test]
async fn a_lost_reply_a_cut_and_a_silent_peer_at_the_relay_apply_start_the_held_run_once() {
    let h = fixture().await;
    let p = proxied(&h).await;
    let database = AppDatabaseName::parse("main").expect("a database name");
    for fault in WireFault::ALL {
        let (call, run) = held_start(&h, &database).await;
        p.warm().await;
        p.proxy.arm(fault.rule());
        let faulted =
            relay_same_db_commands(&p.pool, StatementLog::Off, None, None, RELAY_BATCH).await;
        let applied_through_fault = faulted.as_ref().map_or(0, |report| report.applied);
        assert_eq!(applied_through_fault, 0, "{fault:?}: {faulted:?}");
        until_the_held_calls_are_free(&h).await;
        let healthy = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
            .await
            .expect("the relay on a healthy connection");
        assert_eq!(
            count(
                &h,
                "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
                run
            )
            .await,
            1,
            "{fault:?}: one run after the healthy pass {healthy:?}"
        );
        let answer = call_answer_perennial(&h.pool, StatementLog::Off, &database, &call)
            .await
            .expect("the call answer");
        assert_eq!(
            answer,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowStarted {
                workflow_run_id: run
            }),
            "{fault:?}"
        );
    }
    assert_eq!(p.proxy.fired(), (1, 1, 1));
    p.pool.close();
    h.teardown().await;
}

const REPLIES: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_signal_replies WHERE workflow_run_id = $1";

/// A caller's signal [`ASK`] to `run`; returns the reference of its reply.
async fn asked(h: &GraphTestHarness, run: Uuid) -> SentSignalRef {
    let receiver = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    };
    let prepared = prepare_signal(
        SignalSendRequest {
            target: receiver,
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    REPLIER.to_owned(),
                ),
            signal_name: ASK.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
            request_id: mint_workflow_id().expect("a request id"),
        },
        SignalSender::Caller,
    )
    .expect("a valid signal");
    let _sent = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the caller's signal");
    SentSignalRef {
        receiver,
        dedup_digest: prepared.dedup_digest(),
    }
}

/// The wait of [`REPLIER`] that takes the caller's [`ASK`].
async fn takes_the_ask(ctx: &mut DurableContext) -> Result<ReceivedSignal, DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: ASK.to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    let until = WaitUntil::Bound(GraphTimerTarget::after_duration(ASK_WAIT_BOUND));
    let answer = ctx.wait_first(&[ask], until).await?;
    let WaitFirstAnswer::SignalReceived { signal, .. } = answer else {
        panic!("expected the caller's signal, got {answer:?}");
    };
    Ok(signal)
}

/// Takes the signal, arms `fault` on the proxy for the next commit, which is
/// the commit of the reply's frontier, and replies.
fn faults_the_reply(
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFault,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let proxy = Arc::clone(proxy);
    move |ctx| {
        Box::pin(async move {
            let signal = takes_the_ask(ctx).await?;
            proxy.arm(fault.rule());
            ctx.reply(&signal, REPLY).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// Takes the signal, replies (a replay reads a stored reply), then completes.
fn replies_then_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let signal = takes_the_ask(ctx).await?;
        ctx.reply(&signal, REPLY).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// Two reads of the reply of `sent` answer the one stored reply.
async fn every_read_answers_the_reply(h: &GraphTestHarness, sent: SentSignalRef) {
    for _read in 0..2 {
        let answer = wait_for_reply(&h.pool, StatementLog::Off, None, sent, REPLY_READ_BOUND)
            .await
            .expect("the caller's read");
        assert_eq!(answer, ReplyWaitAnswer::Replied(REPLY.to_vec()));
    }
}

#[tokio::test]
async fn a_lost_reply_a_cut_and_a_silent_peer_at_a_reply_frontier_leave_one_reply_that_every_read_answers(
) {
    let h = fixture().await;
    let p = proxied(&h).await;
    for fault in WireFault::ALL {
        let run = h.start_graph(REPLIER, 1, b"{}").await;
        let sent = asked(&h, run).await;
        let begun = begin_on_direct_pool(&h, REPLIER).await;
        p.warm().await;
        let options = DurableRunOptions::for_test_url(h.db.url());
        let faulted = run_durable_wake_up(
            Arc::clone(&p.pool),
            StatementLog::Off,
            &begun,
            &options,
            faults_the_reply(&p.proxy, fault),
        )
        .await;
        assert!(
            faulted.is_err(),
            "{fault:?}: the wake-up answered {faulted:?}"
        );
        let expected_before = match fault.server_outcome() {
            ServerOutcome::Committed => 1,
            ServerOutcome::RolledBack => 0,
        };
        assert_eq!(count(&h, REPLIES, run).await, expected_before, "{fault:?}");
        let again = run_durable_wake_up(
            Arc::clone(&h.pool),
            StatementLog::Off,
            &begun,
            &options,
            replies_then_completes,
        )
        .await
        .expect("the same wake-up on a healthy connection");
        assert!(
            matches!(again.outcome, DurableTurnOutcome::Completed { .. }),
            "{fault:?}: {:?}",
            again.outcome
        );
        assert_eq!(count(&h, REPLIES, run).await, 1, "{fault:?}: one reply");
        every_read_answers_the_reply(&h, sent).await;
    }
    assert_eq!(p.proxy.fired(), (1, 1, 1));
    p.pool.close();
    h.teardown().await;
}

/// How long the database stays cut off while a held wake-up end is sent
/// again: at least two failed sends (the first wait is 500 ms, the second
/// 1 s).
const CUT_OFF_FOR: Duration = Duration::from_millis(1_800);
/// The self-stop bound of the held end store of the test whose database
/// never answers again.
const SHORT_SELF_STOP: Duration = Duration::from_millis(2_500);

/// The state of the wake-up entry of `run`, or none when it has no entry.
async fn entry_state(h: &GraphTestHarness, run: Uuid) -> Option<i16> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up entry")
        .map(|row| row.get(0))
}

/// The yield that the worker writes for the begun wake-up `begun` whose
/// child could not commit its end.
fn yield_of(begun: &BegunWakeUp) -> YieldWakeUpRequest {
    YieldWakeUpRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded: 0,
        next_route_id: None,
    }
}

/// A wake-up end that the worker writes while its database is cut off
/// (every send fails: the open connection at its read, each new one at
/// once) is held in the held end store and sent again by the resend rule
/// of the end path; once the database answers again the next send applies,
/// so the entry goes back to waiting at once and never waits for the
/// reaper, and the store holds nothing after. An end whose database never
/// answers again within the self-stop bound stops the worker by the
/// liveness rule (the claim gate closes) and writes nothing.
#[tokio::test]
async fn a_wake_up_end_whose_database_is_cut_off_is_held_and_sent_again_until_it_is_written() {
    let h = fixture().await;
    let p = proxied(&h).await;

    let _run = h.start_graph(PLAIN, 1, b"{}").await;
    let begun = begin_on_direct_pool(&h, PLAIN).await;
    let run = begun.workflow_run_id;
    let state = LivenessState::new(tokio_util::sync::CancellationToken::new());
    let ends = test_held_ends_on(state.gate(), LockRegains::new(), Duration::from_secs(60));
    p.warm().await;
    p.proxy.cut_connections();
    let request = yield_of(&begun);
    let (pool, request_ref) = (Arc::clone(&p.pool), &request);
    let restore = async {
        tokio::time::sleep(CUT_OFF_FOR).await;
        p.proxy.restore_connections();
    };
    let (written, ()) = tokio::join!(
        write_held_wake_up_end(&ends, run, move || {
            let pool = Arc::clone(&pool);
            async move { yield_wake_up(&pool, StatementLog::Off, request_ref).await }
        }),
        restore,
    );
    assert!(
        matches!(
            written,
            HeldStatementWrite::Written(WakeUpReleaseOutcome::Released)
        ),
        "{written:?}"
    );
    assert!(p.proxy.refused_connections() >= 1, "the cut met the sends");
    assert_eq!(entry_state(&h, run).await, Some(1), "the entry waits again");
    assert_eq!(ends.ends_in_flight(), 0, "the store holds nothing after");
    assert_eq!(state.end_path_stop(), EndPathStopSeen::NotRequested);

    let _second = h.start_graph(PLAIN, 1, b"{}").await;
    let stuck = begin_on_direct_pool(&h, PLAIN).await;
    let never = stuck.workflow_run_id;
    let short = test_held_ends_on(state.gate(), LockRegains::new(), SHORT_SELF_STOP);
    p.proxy.cut_connections();
    let request = yield_of(&stuck);
    let (pool, request_ref) = (Arc::clone(&p.pool), &request);
    let refused = write_held_wake_up_end(&short, never, move || {
        let pool = Arc::clone(&pool);
        async move { yield_wake_up(&pool, StatementLog::Off, request_ref).await }
    })
    .await;
    let HeldStatementWrite::ReachedSelfStop { stop, sends } = refused else {
        panic!("the end reaches its self-stop bound: {refused:?}");
    };
    assert!(sends >= 2, "{sends} sends");
    assert!(matches!(
        stop,
        EndPathStop::PastSelfStop {
            subject: EndSubject::WakeUp(subject),
            ..
        } if subject == never
    ));
    assert_eq!(state.end_path_stop(), EndPathStopSeen::Requested(stop));
    assert_eq!(short.claim_gate(), ClaimGate::LivenessClosed);
    assert_eq!(short.ends_in_flight(), 0);
    assert_eq!(
        entry_state(&h, never).await,
        Some(2),
        "nothing was written: the entry stays claimed by its worker"
    );
    p.proxy.restore_connections();
    p.pool.close();
    h.teardown().await;
}
