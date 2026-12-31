//! Live PostgreSQL tests of the workflow run wait: the end that a notice wakes, through a pause; the limit that passes on a quarantined run; a zero limit and an absent run.

use crate::durable::frontier::DurableContext;
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_db::db::ConnectPurpose;
use perennial_core_db::db_test_support::silent_server::SilentServer;
use perennial_core_model::catalog::{WorkflowRunState, WorkflowRunStateCode};
use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::process_listener::ProcessListener;
use perennial_core_store::broker::workflow_waits::{
    wait_workflow_run_end, WorkflowWaitOptions, WorkflowWaitOutcome,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.w")
    });
    GraphTestHarness::new(cfg).await
}

fn yields(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Yield)
    })
}

fn completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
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

fn options(h: &GraphTestHarness, max_wait: Duration, slice: Duration) -> WorkflowWaitOptions {
    WorkflowWaitOptions {
        max_wait: Some(max_wait),
        known_retention_class_id: Some(h.workflow_class_id),
        repoll_slice: slice,
        ..WorkflowWaitOptions::default()
    }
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

#[tokio::test]
async fn a_wait_waits_through_a_pause_and_answers_the_end_at_the_run_end_notice() {
    let h = fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let first = h.durable_turn_of("dur.w", yields).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Yield { .. }));
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let listener = ProcessListener::on_session_url(
        h.db.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let wait_pool = std::sync::Arc::clone(&h.pool);
    let opts = options(&h, Duration::from_secs(60), Duration::from_secs(30));
    let started = Instant::now();
    let waiter = tokio::spawn(async move {
        wait_workflow_run_end(
            &wait_pool,
            Some(&listener),
            StatementLog::Off,
            run,
            &opts,
            None,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !waiter.is_finished(),
        "a paused run does not answer the wait"
    );
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let ended = h.durable_turn_of("dur.w", completes).await;
    assert!(matches!(
        ended.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    send_owed_notices(&h).await;
    let outcome = waiter.await.expect("the wait task").expect("the wait");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the notice woke the wait before its 30 s slice"
    );
    match outcome {
        WorkflowWaitOutcome::Ended(detail) => {
            assert_eq!(detail.run.state, WorkflowRunState::Completed);
        }
        other @ (WorkflowWaitOutcome::TimedOut { .. }
        | WorkflowWaitOutcome::Absent { .. }
        | WorkflowWaitOutcome::OfAnotherDefinition { .. }) => {
            panic!("expected the end, got {other:?}")
        }
    }
    h.teardown().await;
}

/// The LISTEN of the wait hangs: the server of its session URL accepts the
/// connection and never answers. The run ends after the first read. The wait
/// hears no notice, and its limit comes before its slice: the read at the
/// limit finds the end.
#[tokio::test]
async fn a_wait_whose_listen_hangs_answers_at_its_limit_the_end_that_came_before_it() {
    let h = fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let server = SilentServer::start().await;
    let listener = ProcessListener::on_session_url(
        &server.url(),
        DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    );
    let opts = options(&h, Duration::from_secs(8), Duration::from_secs(60));
    let log = StatementLog::Off;
    let (outcome, _connection) = tokio::join!(
        wait_workflow_run_end(&h.pool, Some(&listener), log, run, &opts, None),
        async {
            // The LISTEN starts after the first read, which found the run open.
            let connection = server.client_connected().await;
            let ended = h.durable_turn_of("dur.w", completes).await;
            assert!(matches!(
                ended.outcome,
                DurableTurnOutcome::Completed { .. }
            ));
            connection
        }
    );
    let outcome = outcome.expect("the wait");
    assert!(
        matches!(
            &outcome,
            WorkflowWaitOutcome::Ended(detail) if detail.run.state == WorkflowRunState::Completed
        ),
        "got {outcome:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_wait_whose_limit_passes_answers_the_quarantined_state_of_its_run() {
    let h = fixture().await;
    let run = h.start_graph("dur.w", 1, b"{}").await;
    let raised = h.durable_turn_of("dur.w", raises).await;
    assert!(matches!(
        raised.outcome,
        DurableTurnOutcome::Quarantined { .. }
    ));
    let opts = options(&h, Duration::from_millis(300), Duration::from_millis(50));
    let outcome = wait_workflow_run_end(&h.pool, None, StatementLog::Off, run, &opts, None)
        .await
        .expect("the wait");
    assert_eq!(
        outcome,
        WorkflowWaitOutcome::TimedOut {
            workflow_run_id: run,
            state: WorkflowRunStateCode::Quarantined,
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_zero_limit_reads_once_and_an_absent_run_answers_its_absence() {
    let h = fixture().await;
    let absent: Uuid = mint_workflow_id().expect("an id");
    let zero = options(&h, Duration::ZERO, Duration::from_millis(50));
    assert!(matches!(
        wait_workflow_run_end(&h.pool, None, StatementLog::Off, absent, &zero, None).await,
        Ok(WorkflowWaitOutcome::Absent { workflow_run_id, .. }) if workflow_run_id == absent
    ));
    let short = options(&h, Duration::from_millis(100), Duration::from_millis(50));
    assert!(matches!(
        wait_workflow_run_end(&h.pool, None, StatementLog::Off, absent, &short, None).await,
        Ok(WorkflowWaitOutcome::Absent { workflow_run_id, .. }) if workflow_run_id == absent
    ));
    h.teardown().await;
}
