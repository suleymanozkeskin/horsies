//! Tests of a commit whose reply is lost, or whose request never reaches the
//! server, on the calls of the engine: the repeat finds the first commit, or
//! nothing was written.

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

use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_durable::durable::graph_steps::execute_graph_wake_up;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions,
    DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url_with_timeout;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::workflow_engine::graph_runtime::{
    mint_child_workflow_run_id, GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal_or_start, request_end, signal_or_start, EndRequestAnswer, EndRequestCommand,
    EndRequestError, SignalDedup, SignalMatchKey, SignalOrStartAnswer, SignalOrStartError,
    SignalOrStartRequest, SignalSendAnswer, SignalSendError, SignalSender,
};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};

/// A durable function that starts one child run.
const PARENT: &str = "dur.reply_parent";
/// The durable function that the child run and the keyed runs are runs of.
const PEER: &str = "dur.reply_peer";
/// The signal of [`PEER`], and the signals of it that a run buffers.
const ASK: &str = "ask";
const ASK_BUFFER: i32 = 8;
/// A graph of one task step that publishes its output as [`OUTPUT`].
const PUBLISHING: &str = "wf.reply_publishing";
const OUTPUT: &str = "output";
/// The end window of the end request.
const END_WINDOW: Duration = Duration::from_secs(3_600);
/// The time bound of a wait for a reply of the end request.
const WAIT_BOUND: Duration = Duration::from_secs(3_600);

/// Connections of the proxied pool: a wake-up's own connection and the one
/// of its calls.
const PROXIED_POOL_CONNECTIONS: u32 = 2;
/// The caller deadline of the proxied pool.
const PROXIED_CALL_BOUND_SECONDS: u32 = 5;

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable(PARENT))
        .with_workflow(durable(PEER).with_signal(ASK, ASK_BUFFER))
        .with_workflow(WorkflowSpecConfig::graph(PUBLISHING).with_published_value(OUTPUT));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(PUBLISHING, 1, |_| {
        let mut step = GraphTaskNodeSpec::new("t.a");
        step.publish_as = Some(OUTPUT.to_owned());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "only", step, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

/// The proxy and a pool whose connections go through it.
struct Proxied {
    proxy: Arc<TaskFaultProxy>,
    pool: Arc<CorePool>,
}

impl Proxied {
    /// Opens every connection of the pool before a fault is armed: a new
    /// connection's own setup never meets the armed fault.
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
        PROXIED_CALL_BOUND_SECONDS,
    );
    let proxied = Proxied {
        proxy,
        pool: Arc::new(pool),
    };
    proxied.warm().await;
    proxied
}

async fn count_of(h: &GraphTestHarness, sql: &str, id: Uuid) -> i64 {
    let observer = h.db.connect().await;
    observer
        .query_one(sql, &[&id])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

async fn total_of(h: &GraphTestHarness, sql: &str) -> i64 {
    let observer = h.db.connect().await;
    observer
        .query_one(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

/// Asserts that exactly `lost` commit replies and `cut` commits before their
/// send were faulted through `proxy`.
fn faults_fired(proxy: &TaskFaultProxy, lost: usize, cut: usize) {
    assert_eq!(
        proxy.fired(),
        (lost, cut, 0),
        "lost replies, cuts, silent peers"
    );
}

/// Arms a lost reply of the next commit, then starts a child run: the next
/// commit is the frontier commit of the child start.
fn starts_a_child_with_a_lost_reply(
    proxy: &Arc<TaskFaultProxy>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let proxy = Arc::clone(proxy);
    move |ctx| {
        Box::pin(async move {
            proxy.arm(WireFaultRule::ResetOnNextCommitReply);
            let _child = ctx
                .start_child(DurableChildRequest::new(PEER, b"{}".to_vec()))
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// Starts a child run and answers its run id as the result.
fn starts_a_child_and_completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let child = ctx
            .start_child(DurableChildRequest::new(PEER, b"{}".to_vec()))
            .await?;
        let id = child.child_workflow_run_id.expect("a child run id");
        Ok(DurableBodyResult::Completed(id.to_string().into_bytes()))
    })
}

const CHILD_RUNS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1";

#[tokio::test]
async fn a_child_start_whose_commit_reply_is_lost_finds_the_same_minted_child_on_its_repeat() {
    let h = fixture().await;
    let p = proxied(&h).await;
    let run = h.start_graph(PARENT, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(PARENT).await;
    let faulted = run_durable_wake_up(
        Arc::clone(&p.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        starts_a_child_with_a_lost_reply(&p.proxy),
    )
    .await;
    assert!(faulted.is_err(), "the wake-up answered {faulted:?}");
    faults_fired(&p.proxy, 1, 0);
    assert_eq!(
        count_of(&h, CHILD_RUNS, run).await,
        1,
        "the start committed"
    );
    let again = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        starts_a_child_and_completes,
    )
    .await
    .expect("the same wake-up on a healthy connection");
    assert!(
        matches!(
            again.outcome,
            DurableTurnOutcome::Completed { .. } | DurableTurnOutcome::Ending { .. }
        ),
        "the run ends, and a child of its default end rule is cancelled with it: {:?}",
        again.outcome
    );
    assert_eq!(count_of(&h, CHILD_RUNS, run).await, 1, "no second child");
    let observer = h.db.connect().await;
    let step: i32 = observer
        .query_one(
            "SELECT step_seq FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND child_workflow_run_id IS NOT NULL",
            &[&run],
        )
        .await
        .expect("the child step")
        .get(0);
    let minted = mint_child_workflow_run_id(run, run, step).expect("a minted child id");
    let stored: Uuid = observer
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the child run")
        .get(0);
    assert_eq!(
        stored, minted,
        "the child id is minted from the run and the step"
    );
    p.pool.close();
    h.teardown().await;
}

#[tokio::test]
async fn a_slice_whose_commit_never_reaches_the_server_writes_neither_the_completion_nor_the_published_value(
) {
    let h = fixture().await;
    let p = proxied(&h).await;
    let run = h.start_graph(PUBLISHING, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let running = h.claim_and_begin_one_task().await.expect("the step runs");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    let begun = h.begin_next_wake_up_of(PUBLISHING).await;
    p.proxy.arm(WireFaultRule::ResetBeforeNextCommitSend);
    let faulted = execute_graph_wake_up(
        &p.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await;
    assert!(faulted.is_err(), "the slice answered {faulted:?}");
    faults_fired(&p.proxy, 0, 1);
    let published = "SELECT count(*) FROM perennial.perennial_workflow_run_published_values \
                     WHERE workflow_run_id = $1";
    assert_eq!(count_of(&h, published, run).await, 0, "no published value");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Active,
        "the completion is not written"
    );
    let again = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await
    .expect("the same wake-up on a healthy connection");
    assert!(
        matches!(
            again,
            perennial_core_durable::durable::graph_steps::GraphWakeUpOutcome::Completed { .. }
        ),
        "got {again:?}"
    );
    assert_eq!(count_of(&h, published, run).await, 1, "the value, once");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    p.pool.close();
    h.teardown().await;
}

/// The keyed signal-or-start of [`PEER`] with its own run id and request id.
fn keyed_call(
    h: &GraphTestHarness,
    key: &str,
) -> perennial_core_store::workflow_engine::signals::PreparedSignalOrStart {
    let mut item = WorkflowStartItem::new(PEER, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, 0).expect("a key"));
    let start = prepare_workflow_start(&item, &Default::default()).expect("a start");
    prepare_signal_or_start(
        SignalOrStartRequest {
            start,
            signal_name: ASK.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByRequestId,
        },
        SignalSender::Caller,
    )
    .expect("a valid call")
}

#[tokio::test]
async fn a_signal_or_start_whose_commit_reply_is_lost_is_repaired_by_its_repeat() {
    let h = fixture().await;
    let p = proxied(&h).await;
    let call = keyed_call(&h, "reply-key");
    p.proxy.arm(WireFaultRule::ResetOnNextCommitReply);
    let lost = signal_or_start(&p.pool, StatementLog::Off, None, None, &call).await;
    assert!(
        matches!(
            lost,
            Err(SignalOrStartError::Signal(
                SignalSendError::OutcomeUnknown { .. }
            )) | Err(SignalOrStartError::Start(_))
        ),
        "got {lost:?}"
    );
    faults_fired(&p.proxy, 1, 0);
    let repeated = signal_or_start(&h.pool, StatementLog::Off, None, None, &call)
        .await
        .expect("the repeat");
    assert!(
        matches!(
            repeated,
            SignalOrStartAnswer::StartedByEarlierCopy { workflow_run_id, .. }
                if workflow_run_id == call.new_run_id()
        ),
        "the repeat finds the run that the first call started: {repeated:?}"
    );
    let runs = total_of(&h, "SELECT count(*) FROM perennial.perennial_workflow_runs").await;
    let signals = total_of(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals",
    )
    .await;
    assert_eq!((runs, signals), (1, 1), "one run and one signal");
    p.pool.close();
    h.teardown().await;
}

fn end_command(h: &GraphTestHarness, run: Uuid) -> EndRequestCommand {
    EndRequestCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        window: END_WINDOW,
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a fault test".to_owned(),
        issuer: EndRequestIssuer::Operator,
    }
}

/// Waits for the first of a signal and the time bound: the run is open.
fn waits_open(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let members = [perennial_core_durable::durable::waits::WaitMember::Signal(
            perennial_core_durable::durable::waits::SignalArrival::EndRequest,
        )];
        let until = perennial_core_durable::durable::waits::WaitUntil::Bound(
            perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget::after_duration(
                WAIT_BOUND,
            ),
        );
        ctx.wait_first(&members, until).await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

#[tokio::test]
async fn a_request_end_whose_commit_reply_is_lost_is_repaired_by_its_repeat() {
    let h = fixture().await;
    let p = proxied(&h).await;
    let run = h.start_graph(PEER, 1, b"{}").await;
    let report = h.durable_turn_of(PEER, waits_open).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "got {:?}",
        report.outcome
    );
    let command = end_command(&h, run);
    p.proxy.arm(WireFaultRule::ResetOnNextCommitReply);
    let lost = request_end(&p.pool, StatementLog::Off, None, None, &command).await;
    assert!(
        matches!(lost, Err(EndRequestError::OutcomeUnknown { .. })),
        "got {lost:?}"
    );
    faults_fired(&p.proxy, 1, 0);
    let repeated = request_end(&h.pool, StatementLog::Off, None, None, &command)
        .await
        .expect("the repeat");
    assert!(
        matches!(repeated, EndRequestAnswer::AlreadyApplied { .. }),
        "got {repeated:?}"
    );
    let commands = count_of(
        &h,
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1",
        run,
    )
    .await;
    assert_eq!(commands, 1, "one command row");
    p.pool.close();
    h.teardown().await;
}
