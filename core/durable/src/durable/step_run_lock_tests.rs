//! The locks of an open database step: the body holds no lock of its run, so a
//! signal, a pause and a cancel of another client come in during the body. The end
//! of the step checks the claim, and the body of a second worker waits for the
//! transaction of the first one.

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

use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::claim_fence_tests::{
    create_ledger, database_target, ledger_rows, steal_the_claim, written_by,
};
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, PreparedSignal, SignalDedup, SignalMatchKey, SignalSendAnswer,
    SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The longest wait for a side of a test.
const SIDE_WAIT: Duration = Duration::from_secs(20);

/// The longest that a call of another client takes during the body: far below the
/// 10 s that a statement of the engine waits for a lock.
const CALL_BOUND: Duration = Duration::from_secs(5);

/// The time in which a body that does not wait would start.
const WOULD_HAVE_STARTED: Duration = Duration::from_millis(500);

/// A wake-up whose database step wrote one row, and holds its transaction open.
struct HeldStep {
    /// Told when the body wrote its row.
    in_the_body: oneshot::Receiver<()>,
    /// Lets the body return.
    go: oneshot::Sender<()>,
    turn: JoinHandle<DurableTurnOutcome>,
}

impl HeldStep {
    fn start(fx: &DurableFixture, begun: BegunWakeUp) -> Self {
        let (tell, in_the_body) = oneshot::channel();
        let (go, gone) = oneshot::channel();
        let (target, options, pool) = (database_target(fx), long_wake_up(fx), Arc::clone(&fx.pool));
        let turn =
            tokio::spawn(async move {
                let mut held = Some((tell, gone));
                let report =
                    run_durable_wake_up(pool, StatementLog::Off, &begun, &options, move |ctx| {
                        Box::pin(async move {
                            let (input, config) = (b"{}".to_vec(), DatabaseStepConfig::default());
                            let _step = ctx
                        .database_step(&target, "work.db", input, config, &[], move |mut db_tx| {
                            let held = held.take();
                            Box::pin(async move {
                                let insert = "INSERT INTO app_ledger (id, label) VALUES (1, 'row')";
                                db_tx.execute_sql("ledger", insert, &[], &[]).await?;
                                if let Some((tell, gone)) = held {
                                    let _told = tell.send(());
                                    let _go = gone.await;
                                }
                                Ok(b"\"done\"".to_vec())
                            })
                        })
                        .await?;
                            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
                        })
                    });
                Box::pin(report).await.expect("the turn runs").outcome
            });
        Self {
            in_the_body,
            go,
            turn,
        }
    }

    async fn until_in_the_body(&mut self) {
        tokio::time::timeout(SIDE_WAIT, &mut self.in_the_body)
            .await
            .expect("the body runs in time")
            .expect("the body tells");
    }

    /// Lets the body return, and gives the outcome of the wake-up.
    async fn let_it_end(self) -> DurableTurnOutcome {
        let _go = self.go.send(());
        self.turn.await.expect("the turn ends")
    }
}

/// A run whose database step is in its body.
async fn run_in_a_step() -> (DurableFixture, Uuid, BegunWakeUp, HeldStep) {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let mut step = HeldStep::start(&fx, begun.clone());
    step.until_in_the_body().await;
    (fx, run, begun, step)
}

fn location(fx: &DurableFixture, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: fx.wf_rc_id,
    }
}

/// The signal `approval` of a client to the parent run `run`.
fn approval_of(fx: &DurableFixture, run: Uuid) -> PreparedSignal {
    let request = SignalSendRequest {
        target: location(fx, run),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.parent".to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    prepare_signal(request, SignalSender::Caller).expect("a valid signal")
}

/// Runs the command `action` on `run` while the body of its step is open.
async fn command_in_the_body(fx: &DurableFixture, run: Uuid, action: WorkflowRunCommandAction) {
    let command = WorkflowRunCommand {
        target: location(fx, run),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "the step is open".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    };
    let answer = run_workflow_run_command(&fx.pool, StatementLog::Off, None, &command);
    let answer = tokio::time::timeout(CALL_BOUND, Box::pin(answer))
        .await
        .expect("the command does not wait for the body")
        .expect("the command is written");
    assert!(
        matches!(answer, CommandAnswer::Applied { .. }),
        "{answer:?}"
    );
}

#[tokio::test]
async fn a_signal_is_written_while_a_database_step_of_its_run_is_open() {
    let (fx, run, _begun, step) = run_in_a_step().await;

    let signal = approval_of(&fx, run);
    let sent = send_signal(&fx.pool, StatementLog::Off, None, None, &signal);
    let answer = tokio::time::timeout(CALL_BOUND, sent)
        .await
        .expect("the signal does not wait for the body");

    assert!(
        matches!(answer, Ok(SignalSendAnswer::Accepted { .. })),
        "{answer:?}"
    );
    let ended = step.let_it_end().await;
    assert!(
        matches!(ended, DurableTurnOutcome::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(ledger_rows(&fx).await, 1);
}

/// The end of the step commits with the writes of the app, as the end of an inline
/// step does. The return of the body goes through a pause, and a cancel ends the run.
#[tokio::test]
async fn a_pause_and_a_cancel_come_in_during_the_body_and_the_step_ends_with_its_writes() {
    const COMPLETED: i16 = 7;
    const CANCELLED: i16 = 9;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    for (action, end) in [
        (WorkflowRunCommandAction::Pause, COMPLETED),
        (cancel, CANCELLED),
    ] {
        let (fx, run, _begun, step) = run_in_a_step().await;

        command_in_the_body(&fx, run, action).await;
        let ended = step.let_it_end().await;

        assert_eq!(ledger_rows(&fx).await, 1, "{ended:?}");
        assert_eq!(written_by(&fx, run).await, (1, 1, 1, 0, end), "{ended:?}");
    }
}

/// Another worker took the run while the body ran: the end of the step finds another
/// claim, and nothing commits.
#[tokio::test]
async fn a_step_whose_run_was_taken_during_the_body_commits_nothing() {
    let (fx, run, _begun, step) = run_in_a_step().await;

    let _generation = steal_the_claim(&fx, run).await;
    let ended = step.let_it_end().await;

    assert_eq!(ended, DurableTurnOutcome::LostClaim);
    assert_eq!(ledger_rows(&fx).await, 0);
    let (steps, task_runs, ends, superseded, _state) = written_by(&fx, run).await;
    assert_eq!((steps, task_runs, ends, superseded), (0, 0, 0, 0));
}

/// The transaction of a step can outlive the claim of its worker. The step of the
/// next worker waits for its end before the body, so two bodies of one run never run
/// at once, and the write is there once.
#[tokio::test]
async fn the_step_of_the_next_worker_waits_for_the_open_step_of_the_last_one() {
    let (fx, run, begun, last) = run_in_a_step().await;
    let begun_next = BegunWakeUp {
        claim_generation: steal_the_claim(&fx, run).await,
        ..begun
    };

    let mut next = HeldStep::start(&fx, begun_next);
    let early = tokio::time::timeout(WOULD_HAVE_STARTED, &mut next.in_the_body).await;
    assert!(early.is_err(), "the next body waits: {early:?}");
    assert_eq!(last.let_it_end().await, DurableTurnOutcome::LostClaim);
    next.until_in_the_body().await;
    let ended = next.let_it_end().await;

    assert!(
        matches!(ended, DurableTurnOutcome::Completed { .. }),
        "{ended:?}"
    );
    assert_eq!(ledger_rows(&fx).await, 1);
}
