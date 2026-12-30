//! Lost commit replies of the workflow calls that have a repeat, against
//! live PostgreSQL through the wire fault proxy of the task-path fault
//! tests: a workflow run start, a signal and a workflow run command. Each
//! call commits, its reply is lost, and it answers `OutcomeUnknown`; its
//! repeat on a healthy connection returns the first call's answer and writes
//! nothing again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use perennial_core_db::db::{CheckoutClass, CorePool};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::pools::session_core_pool_for_test_url_with_timeout;
use perennial_core_store::broker::repeat::{
    repeat_workflow_start, LeftOutOptions, OutcomeUnknownWorkflowStart, RepeatOutcome,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendAnswer, SignalSendError,
    SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};

/// A durable function with the signal [`ASK`].
const DURABLE: &str = "dur.repeat";
/// A signal of [`DURABLE`].
const ASK: &str = "ask";
/// The signals of [`ASK`] that a run buffers.
const ASK_BUFFER: i32 = 8;

/// Connections of the proxied pool: one call at a time.
const PROXIED_POOL_CONNECTIONS: u32 = 1;
/// The caller deadline of the proxied pool.
const PROXIED_CALL_BOUND_SECONDS: u32 = 5;

async fn fixture() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    }
    .with_signal(ASK, ASK_BUFFER);
    GraphTestHarness::new(HarnessConfig::default().with_workflow(durable)).await
}

/// The proxy and a pool of one warm connection through it: the connection's
/// own setup never meets the armed fault.
async fn proxied(h: &GraphTestHarness) -> (TaskFaultProxy, CorePool) {
    let proxy = TaskFaultProxy::start_for_url(h.db.url()).await;
    let pool = session_core_pool_for_test_url_with_timeout(
        &proxy.proxy_url_for(h.db.url()),
        PROXIED_POOL_CONNECTIONS,
        PROXIED_CALL_BOUND_SECONDS,
    );
    let deadline = pool.caller_work_deadline();
    let warm = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("open the proxied connection");
    drop(warm);
    (proxy, pool)
}

/// Arms a lost reply of the next `COMMIT` through `proxy`.
fn lose_next_commit_reply(proxy: &TaskFaultProxy) {
    proxy.arm(WireFaultRule::ResetOnNextCommitReply);
}

/// Asserts that exactly `lost` commit replies were lost through `proxy`.
fn lost_replies(proxy: &TaskFaultProxy, lost: usize) {
    assert_eq!(
        proxy.fired(),
        (lost, 0, 0),
        "lost replies, cuts, silent peers"
    );
}

async fn count_of(h: &GraphTestHarness, sql: &str, id: Uuid) -> i64 {
    let observer = h.db.connect().await;
    observer
        .query_one(sql, &[&id])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

#[tokio::test]
async fn a_start_whose_commit_reply_is_lost_answers_outcome_unknown_and_its_repeat_from_the_text_returns_the_first_run(
) {
    let h = fixture().await;
    let (proxy, pool) = proxied(&h).await;
    let item = WorkflowStartItem::new(DURABLE, Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    lose_next_commit_reply(&proxy);
    let lost = start_workflow(
        &pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await;
    assert!(
        matches!(lost, Err(StartWorkflowError::OutcomeUnknown { .. })),
        "got {lost:?}"
    );
    lost_replies(&proxy, 1);
    let text = OutcomeUnknownWorkflowStart {
        start: prepared.clone(),
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
        class: LeftOutOptions::AsTheCallReadThem,
    }
    .to_text()
    .expect("the repeat text");
    let parsed = OutcomeUnknownWorkflowStart::parse(&text).expect("parse the repeat text");
    let repaired = repeat_workflow_start(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &parsed.start,
    )
    .await
    .expect("the repeat");
    let RepeatOutcome::Repaired {
        first_call_committed: true,
        answer,
    } = repaired
    else {
        panic!("expected the repair of a committed start, got {repaired:?}");
    };
    let StartWorkflowItemOutcome::Started {
        workflow_run_id: run,
        ..
    } = answer.item
    else {
        panic!("expected the first start's run, got {:?}", answer.item);
    };
    let runs = count_of(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
        run,
    )
    .await;
    assert_eq!(runs, 1, "the repeat wrote no second run");
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_whose_commit_reply_is_lost_answers_outcome_unknown_and_its_repeat_returns_the_first_answer(
) {
    let h = fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let (proxy, pool) = proxied(&h).await;
    let prepared = prepare_signal(
        SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: h.workflow_class_id,
            },
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    DURABLE.to_owned(),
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
    lose_next_commit_reply(&proxy);
    let lost = send_signal(&pool, StatementLog::Off, None, None, &prepared).await;
    assert!(
        matches!(lost, Err(SignalSendError::OutcomeUnknown { .. })),
        "got {lost:?}"
    );
    lost_replies(&proxy, 1);
    let repeated = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the repeat");
    let observer = h.db.connect().await;
    let stored_seq: i64 = observer
        .query_one(
            "SELECT signal_seq FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the one signal row")
        .get(0);
    assert!(
        matches!(repeated, SignalSendAnswer::AlreadyApplied { signal_seq, .. } if signal_seq == stored_seq),
        "the repeat answers the first send's signal: {repeated:?}"
    );
    h.teardown().await;
}

fn command(
    h: &GraphTestHarness,
    run: Uuid,
    action: WorkflowRunCommandAction,
) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a fault test".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    }
}

/// Runs `command` through the proxy with its commit reply lost, then repeats
/// it on the direct pool; returns the repeat's answer.
async fn lost_then_repeated(
    h: &GraphTestHarness,
    proxied: &(TaskFaultProxy, CorePool),
    command: &WorkflowRunCommand,
) -> CommandAnswer {
    let (proxy, pool) = proxied;
    lose_next_commit_reply(proxy);
    let lost = run_workflow_run_command(pool, StatementLog::Off, None, command).await;
    assert!(
        matches!(lost, Err(CommandError::OutcomeUnknown { .. })),
        "got {lost:?}"
    );
    run_workflow_run_command(&h.pool, StatementLog::Off, None, command)
        .await
        .expect("the repeat")
}

#[tokio::test]
async fn a_run_command_whose_commit_reply_is_lost_answers_outcome_unknown_and_its_repeat_answers_already_applied(
) {
    let h = fixture().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let proxied = proxied(&h).await;
    let pause = command(&h, run, WorkflowRunCommandAction::Pause);
    let repeated = lost_then_repeated(&h, &proxied, &pause).await;
    assert!(
        matches!(repeated, CommandAnswer::AlreadyApplied { .. }),
        "got {repeated:?}"
    );
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Paused
    );
    let resume = command(&h, run, WorkflowRunCommandAction::Resume);
    let repeated = lost_then_repeated(&h, &proxied, &resume).await;
    assert!(
        matches!(repeated, CommandAnswer::AlreadyApplied { .. }),
        "got {repeated:?}"
    );
    lost_replies(&proxied.0, 2);
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Active
    );
    let rows = count_of(
        &h,
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1",
        run,
    )
    .await;
    assert_eq!(rows, 2, "one command row for each command id");
    h.teardown().await;
}
