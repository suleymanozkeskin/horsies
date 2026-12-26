//! Fault tests of a durable database step: its transaction holds the run
//! fence, the business writes, the attempt record, the step outcome and the
//! hook runs. Each test checks the business table against the recorded step
//! outcome after the failure and its recovery.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{oneshot, Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::claim_fence_tests::{
    create_ledger, database_target, ledger_rows, steal_the_claim, written_by,
};
use super::tests::{database_step_attempts, flaky_retry_options, DurableFixture};
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::catalog::{BuiltInCode, SeatEndCode};
use crate::core::config::app_databases::AppDatabaseName;
use crate::db::{CheckoutClass, CorePool, StatementFailure};
use crate::worker::task_path_fault_tests::{TaskFaultProxy, WireFaultRule};
use crate::workflow_engine::wake_up::BegunWakeUp;

const LEDGER_ROW: &str = "INSERT INTO app_ledger VALUES (1, 'once')";

/// The recorded outcome of the database step of the run.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedStepOutcome {
    Succeeded,
    Failed { error_code: String },
}

fn recorded_outcome_of(
    state: i16,
    outcome_kind: i16,
    error_code: Option<String>,
) -> RecordedStepOutcome {
    match (state, outcome_kind, error_code) {
        (4, 1, None) => RecordedStepOutcome::Succeeded,
        (5, 2, Some(error_code)) => RecordedStepOutcome::Failed { error_code },
        (state, outcome_kind, error_code) => panic!(
            "the database step recorded state {state}, outcome kind {outcome_kind}, \
             error code {error_code:?}"
        ),
    }
}

/// Reads the recorded outcome row and the state of the database step `step_seq`
/// of `run`.
async fn recorded_step_outcome(
    fx: &DurableFixture,
    run: Uuid,
    step_seq: i32,
) -> RecordedStepOutcome {
    let row = fx
        .db
        .client()
        .query_opt(
            "SELECT s.state, o.outcome_kind, c.code \
             FROM horsies.horsies_workflow_run_steps s \
             JOIN horsies.horsies_workflow_run_step_outcomes o \
               ON o.workflow_run_id = s.workflow_run_id \
              AND o.step_seq = s.step_seq \
              AND o.retention_class_id = s.retention_class_id \
             LEFT JOIN horsies.horsies_error_codes c ON c.error_code_id = o.error_code_id \
             WHERE s.workflow_run_id = $1 AND s.step_seq = $2 AND s.kind = 3",
            &[&run, &step_seq],
        )
        .await
        .expect("read the recorded step outcome");
    let row = row.expect("the database step has a recorded outcome");
    recorded_outcome_of(row.get(0), row.get(1), row.get(2))
}

/// Asserts that the business table matches the recorded step outcome: a
/// succeeded step keeps its one row, and a failed step keeps no row.
async fn assert_ledger_matches_outcome(fx: &DurableFixture, run: Uuid) -> RecordedStepOutcome {
    let outcome = recorded_step_outcome(fx, run, 1).await;
    let rows = ledger_rows(fx).await;
    match outcome {
        RecordedStepOutcome::Succeeded => {
            assert_eq!(rows, 1, "a succeeded step keeps its business row");
        }
        RecordedStepOutcome::Failed { .. } => {
            assert_eq!(rows, 0, "a failed step rolled its business row back");
        }
    }
    outcome
}

/// Asserts that the step has one final attempt, with `ended_how` and
/// `error_code`, and no superseded attempt.
async fn assert_single_attempt(
    fx: &DurableFixture,
    run: Uuid,
    ended_how: SeatEndCode,
    error_code: Option<&str>,
) {
    let (superseded, (final_attempt, actual_ended_how, actual_code)) =
        database_step_attempts(fx, run).await;
    assert_eq!(superseded, Vec::<i16>::new());
    assert_eq!(final_attempt, 1);
    assert_eq!(actual_ended_how, ended_how.to_db_code());
    assert_eq!(actual_code.as_deref(), error_code);
}

async fn insert_ledger_row(
    db_tx: &mut DatabaseStepTx<'_, '_>,
) -> Result<(), DatabaseStepBodyError> {
    db_tx.execute_sql("ledger", LEDGER_ROW, &[], &[]).await?;
    Ok(())
}

type StepBodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>>;

trait StepBody:
    for<'a, 'tx> FnMut(DatabaseStepTx<'a, 'tx>) -> StepBodyFuture<'a> + Send + 'static
{
}

impl<F> StepBody for F where
    F: for<'a, 'tx> FnMut(DatabaseStepTx<'a, 'tx>) -> StepBodyFuture<'a> + Send + 'static
{
}

/// Runs one wake-up turn of `begun` with one database step `work.db` on
/// `target`, using `body`, and completes the run with the step's outcome
/// discarded.
async fn step_turn(
    pool: Arc<CorePool>,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    target: DatabaseStepTarget,
    config: DatabaseStepConfig,
    body: impl StepBody,
) -> Result<DurableWakeUpReport, BrokerError> {
    run_durable_wake_up(pool, StatementLog::Off, begun, options, move |ctx| {
        Box::pin(async move {
            let mut body = body;
            let _step = ctx
                .database_step(
                    &target,
                    "work.db",
                    b"{}".to_vec(),
                    config,
                    &[],
                    move |db_tx| body(db_tx),
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    })
    .await
}

/// Opens and warms the one plaintext connection of the proxy pool before a
/// fault is armed.
pub(super) async fn warm_plaintext_proxy_pool(
    proxy: &TaskFaultProxy,
    db_url: &str,
) -> Arc<CorePool> {
    let pool = Arc::new(
        crate::broker::pools::session_core_pool_for_test_url_with_timeout(
            &proxy.plaintext_url_for(db_url),
            1,
            5,
        ),
    );
    let warm = pool
        .checkout_before(CheckoutClass::Batch, pool.caller_work_deadline())
        .await
        .expect("open the proxied connection before arming the fault");
    drop(warm);
    pool
}

/// Gives `begun` the next claim generation of its run after its wake-up failed
/// or was cancelled before it released the claim.
async fn next_claim_after_fault(fx: &DurableFixture, begun: &BegunWakeUp) -> BegunWakeUp {
    let generation = steal_the_claim(fx, begun.workflow_run_id).await;
    BegunWakeUp {
        claim_generation: generation,
        ..begun.clone()
    }
}

/// Asserts that the run wrote no step, no task run, no attempt end and no
/// superseded attempt.
async fn assert_no_step_writes(fx: &DurableFixture, run: Uuid) {
    let (steps, task_runs, ends, superseded, _) = written_by(fx, run).await;
    assert_eq!((steps, task_runs, ends, superseded), (0, 0, 0, 0));
}

/// Asserts that the step failed with `error_code` and `ended_how`, and that the
/// business table rolled back.
async fn assert_failed_step(
    fx: &DurableFixture,
    run: Uuid,
    error_code: &str,
    ended_how: SeatEndCode,
) {
    let outcome = assert_ledger_matches_outcome(fx, run).await;
    assert_eq!(
        outcome,
        RecordedStepOutcome::Failed {
            error_code: error_code.to_owned(),
        }
    );
    assert_single_attempt(fx, run, ended_how, Some(error_code)).await;
}

/// Asserts that the recovered step succeeded and kept its business row.
async fn assert_recovered_success(fx: &DurableFixture, run: Uuid) {
    assert_eq!(
        assert_ledger_matches_outcome(fx, run).await,
        RecordedStepOutcome::Succeeded
    );
    assert_single_attempt(fx, run, SeatEndCode::BodyEnded, None).await;
}

/// The body that inserts one business row, counts its runs, and returns
/// `"done"`.
fn inserting_body(runs: Arc<AtomicUsize>) -> impl StepBody {
    move |mut db_tx| {
        let runs = Arc::clone(&runs);
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            insert_ledger_row(&mut db_tx).await?;
            Ok(b"\"done\"".to_vec())
        })
    }
}

/// The body that inserts one business row, arms the lost COMMIT reply, and
/// returns `"done"`.
fn lost_commit_reply_body(runs: Arc<AtomicUsize>, proxy: Arc<TaskFaultProxy>) -> impl StepBody {
    move |mut db_tx| {
        let runs = Arc::clone(&runs);
        let proxy = Arc::clone(&proxy);
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            insert_ledger_row(&mut db_tx).await?;
            proxy.arm(WireFaultRule::ResetOnNextCommitReply);
            Ok(b"\"done\"".to_vec())
        })
    }
}

/// The body that inserts one business row, locks row 2, tells the blocker to
/// wait on row 2, then locks row 1 and meets the deadlock (`40P01`).
fn deadlocking_body(runs: Arc<AtomicUsize>, go: Arc<Notify>) -> impl StepBody {
    move |mut db_tx| {
        let runs = Arc::clone(&runs);
        let go = Arc::clone(&go);
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            insert_ledger_row(&mut db_tx).await?;
            db_tx
                .execute_sql(
                    "lock_row2",
                    "UPDATE lock_target SET v = 22 WHERE id = 2",
                    &[],
                    &[],
                )
                .await?;
            go.notify_one();
            tokio::time::sleep(Duration::from_millis(50)).await;
            db_tx
                .execute_sql(
                    "deadlock_timeout",
                    "SET LOCAL deadlock_timeout = '10ms'",
                    &[],
                    &[],
                )
                .await?;
            db_tx
                .execute_sql(
                    "lock_row1",
                    "UPDATE lock_target SET v = 11 WHERE id = 1",
                    &[],
                    &[],
                )
                .await?;
            Ok(b"\"done\"".to_vec())
        })
    }
}

/// The body that inserts one business row, tells its canceller that it runs,
/// then sleeps until the cancelled wake-up stops it.
fn cancelling_body(runs: Arc<AtomicUsize>, started: Arc<Notify>) -> impl StepBody {
    move |mut db_tx| {
        let runs = Arc::clone(&runs);
        let started = Arc::clone(&started);
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            insert_ledger_row(&mut db_tx).await?;
            started.notify_one();
            db_tx
                .execute_sql("slow", "SELECT pg_sleep(10)", &[], &[])
                .await?;
            Ok(b"\"done\"".to_vec())
        })
    }
}

/// Starts a blocker that locks row 1, tells `ready`, then waits for `go` and
/// updates row 2.
fn lock_row_one_and_await_go(
    blocker_url: String,
    ready: oneshot::Sender<()>,
) -> (tokio::task::JoinHandle<()>, Arc<Notify>) {
    let go = Arc::new(Notify::new());
    let blocker_go = Arc::clone(&go);
    let handle = tokio::spawn(async move {
        let client = crate::test_support::connect(&blocker_url).await;
        client
            .batch_execute("BEGIN")
            .await
            .expect("begin the blocker");
        let _locked: i32 = client
            .query_one("SELECT v FROM lock_target WHERE id = 1 FOR UPDATE", &[])
            .await
            .expect("lock row 1")
            .get(0);
        let _ = ready.send(());
        blocker_go.notified().await;
        let _updated = client
            .execute("UPDATE lock_target SET v = 21 WHERE id = 2", &[])
            .await
            .expect("update row 2");
        client
            .batch_execute("COMMIT")
            .await
            .expect("commit the blocker");
    });
    (handle, go)
}

/// A database step whose COMMIT succeeds but whose reply is lost commits its
/// business row, its attempt end and its step outcome. The next wake-up reads
/// the recorded outcome and does not run the step body again.
#[tokio::test]
async fn a_lost_commit_reply_keeps_the_committed_step_outcome_and_the_next_wake_up_does_not_run_the_body(
) {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let proxied = warm_plaintext_proxy_pool(&proxy, fx.db.url()).await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&proxied),
        app_database: AppDatabaseName::parse("main_db").expect("the app database name"),
        ids: crate::client::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let runs = Arc::new(AtomicUsize::new(0));
    let lost = step_turn(
        Arc::clone(&proxied),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        target,
        DatabaseStepConfig::default(),
        lost_commit_reply_body(Arc::clone(&runs), Arc::clone(&proxy)),
    )
    .await;

    assert_eq!(
        proxy.fired(),
        (1, 0, 0),
        "one commit reply lost; result: {lost:?}"
    );
    assert!(
        matches!(
            lost,
            Err(BrokerError::Statement(
                StatementFailure::OutcomeUnknown { .. }
            ))
        ),
        "the lost COMMIT reply is unknown: {lost:?}"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let before = assert_ledger_matches_outcome(&fx, run).await;
    assert_eq!(before, RecordedStepOutcome::Succeeded);
    let (steps, task_runs, ends, superseded, _) = written_by(&fx, run).await;
    assert_eq!((steps, task_runs, ends, superseded), (1, 1, 1, 0));

    let next = next_claim_after_fault(&fx, &begun).await;
    let recovered = step_turn(
        Arc::clone(&fx.pool),
        &next,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        inserting_body(Arc::clone(&runs)),
    )
    .await
    .expect("the next wake-up reads the recorded outcome");
    assert!(
        matches!(recovered.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        recovered.outcome
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the step body ran once");
    assert_eq!(assert_ledger_matches_outcome(&fx, run).await, before);
    assert_single_attempt(&fx, run, SeatEndCode::BodyEnded, None).await;
    proxied.close();
}

/// A deadlock inside the body rolls its business write back; the transaction
/// is lost and the next wake-up runs the step again and commits its one row.
#[tokio::test]
async fn a_deadlock_inside_the_body_rolls_back_the_business_write_and_the_next_wake_up_runs_the_step_again(
) {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    fx.db
        .client()
        .batch_execute(
            "CREATE TABLE lock_target (id integer PRIMARY KEY, v integer NOT NULL); \
             INSERT INTO lock_target (id, v) VALUES (1, 10), (2, 20)",
        )
        .await
        .expect("create the lock table");
    let (ready, ready_wait) = oneshot::channel();
    let (blocker, go) = lock_row_one_and_await_go(fx.db.url().to_owned(), ready);
    tokio::time::timeout(Duration::from_secs(5), ready_wait)
        .await
        .expect("the blocker locks in time")
        .expect("the blocker tells");
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let runs = Arc::new(AtomicUsize::new(0));
    let failed = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        deadlocking_body(Arc::clone(&runs), go),
    )
    .await;
    let error = failed.expect_err("the deadlock loses the transaction");
    assert!(error.is_retryable(), "the deadlock is transient: {error:?}");
    blocker.await.expect("the blocker finishes");
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_rows(&fx).await, 0);
    assert_no_step_writes(&fx, run).await;

    let next = next_claim_after_fault(&fx, &begun).await;
    let recovered = step_turn(
        Arc::clone(&fx.pool),
        &next,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        inserting_body(Arc::clone(&runs)),
    )
    .await
    .expect("the next wake-up runs the step again");
    assert!(
        matches!(recovered.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        recovered.outcome
    );
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_recovered_success(&fx, run).await;
}

/// A statement timeout inside the body (SQLSTATE 57014) rolls the business
/// write back and records the failed step outcome `TASK_TIMEOUT`.
#[tokio::test]
async fn a_statement_timeout_inside_the_body_rolls_back_the_business_write_and_records_task_timeout(
) {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let config = DatabaseStepConfig {
        step_timeout: Some(Duration::from_millis(200)),
        ..DatabaseStepConfig::default()
    };
    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        config,
        move |mut db_tx| {
            let counted = Arc::clone(&counted);
            Box::pin(async move {
                counted.fetch_add(1, Ordering::SeqCst);
                insert_ledger_row(&mut db_tx).await?;
                db_tx
                    .execute_sql("slow", "SELECT pg_sleep(5)", &[], &[])
                    .await?;
                Ok(b"\"done\"".to_vec())
            })
        },
    )
    .await
    .expect("the timeout turn records the failure");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_failed_step(
        &fx,
        run,
        BuiltInCode::TaskTimeout.as_str(),
        SeatEndCode::TimeLimitAloneInOwnCode,
    )
    .await;
}

/// A body that goes on after its timeout learns that the timeout stopped it, and
/// not that its connection was lost. The attempt ends with `TASK_TIMEOUT`.
#[tokio::test]
async fn a_statement_after_the_timeout_of_the_step_is_refused_with_the_timeout_as_its_cause() {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (told, heard) = oneshot::channel();
    let mut told = Some(told);
    let config = DatabaseStepConfig {
        step_timeout: Some(Duration::from_millis(200)),
        ..DatabaseStepConfig::default()
    };
    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        config,
        move |mut db_tx| {
            let told = told.take().expect("one run of the body");
            Box::pin(async move {
                insert_ledger_row(&mut db_tx).await?;
                while db_tx.stopped_by().is_none() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let late = crate::host::StepStatement {
                    sql: "SELECT 1".to_owned(),
                    params: Vec::new(),
                };
                let answer = crate::host::answer_step_statement(&mut db_tx, &late).await?;
                told.send(answer).expect("the test waits for the answer");
                Ok(b"\"done\"".to_vec())
            })
        },
    )
    .await
    .expect("the timeout turn records the failure");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(
        heard.await.expect("the body ran its late statement"),
        crate::host::StepStatementOutcome::Refused(
            crate::host::StepStatementRefusal::StepStopped {
                by: StepStopCause::StepTimeout,
            }
        )
    );
    assert_failed_step(
        &fx,
        run,
        BuiltInCode::TaskTimeout.as_str(),
        SeatEndCode::TimeLimitAloneInOwnCode,
    )
    .await;
    assert_eq!(ledger_rows(&fx).await, 0, "nothing committed");
}

/// Sets the stored value limit that the cluster registered to 1 KiB.
async fn register_a_limit_of_one_kibibyte(fx: &DurableFixture) {
    fx.db
        .client()
        .batch_execute("UPDATE horsies.horsies_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("the settings row is written");
}

/// The limit that the cluster registered judges the output of a step. A client
/// whose definitions declare a lower one refuses nothing that it takes.
#[tokio::test]
async fn an_output_above_the_declared_limit_and_below_the_registered_one_completes() {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    register_a_limit_of_one_kibibyte(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let config = DatabaseStepConfig {
        stored_value_limit: 4,
        ..DatabaseStepConfig::default()
    };
    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        config,
        inserting_body(Arc::new(AtomicUsize::new(0))),
    )
    .await
    .expect("the turn runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_recovered_success(&fx, run).await;
}

/// A returned value above the stored value limit is refused after the body's
/// business write: the write rolls back and the failed step outcome is
/// `RESULT_TOO_LARGE`. No policy retries it, also not one that names the code.
#[tokio::test]
async fn a_return_value_refused_after_business_writes_rolls_the_writes_back_and_records_result_too_large(
) {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    register_a_limit_of_one_kibibyte(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let names_the_code = String::from_utf8(flaky_retry_options(4, 1))
        .expect("the options are text")
        .replace("FLAKY", BuiltInCode::ResultTooLarge.as_str());
    let config = DatabaseStepConfig {
        retry: StepRetry::from_stored_options(names_the_code.as_bytes()),
        ..DatabaseStepConfig::default()
    };
    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        config,
        move |mut db_tx| {
            let counted = Arc::clone(&counted);
            Box::pin(async move {
                counted.fetch_add(1, Ordering::SeqCst);
                insert_ledger_row(&mut db_tx).await?;
                Ok(vec![b'x'; 1_024])
            })
        },
    )
    .await
    .expect("the refused return value records the failure");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_failed_step(
        &fx,
        run,
        BuiltInCode::ResultTooLarge.as_str(),
        SeatEndCode::BodyEnded,
    )
    .await;
}

/// The commit of the step would refuse a deferred constraint that the body
/// broke. The step checks it before, while the failure of the body can still be
/// written: the writes roll back, and the attempt fails.
#[tokio::test]
async fn a_deferred_constraint_that_the_body_broke_is_a_failure_of_the_body() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute(
            "CREATE TABLE app_ledger (id integer, label text NOT NULL, \
             CONSTRAINT app_ledger_once UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)",
        )
        .await
        .expect("create the app table");
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        |mut db_tx| {
            Box::pin(async move {
                insert_ledger_row(&mut db_tx).await?;
                insert_ledger_row(&mut db_tx).await?;
                Ok(b"\"done\"".to_vec())
            })
        },
    )
    .await
    .expect("the broken constraint records the failure");

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_failed_step(
        &fx,
        run,
        BuiltInCode::UnhandledException.as_str(),
        SeatEndCode::BodyEnded,
    )
    .await;
}

/// The role that a body sets for its own statements does not reach the engine:
/// the end of the step is written in the role of the worker.
#[tokio::test]
async fn a_role_that_the_body_set_does_not_reach_the_end_of_the_step() {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        |mut db_tx| {
            Box::pin(async move {
                insert_ledger_row(&mut db_tx).await?;
                // A role of PostgreSQL itself, which may write no table.
                db_tx
                    .execute_sql("role", "SET LOCAL ROLE pg_read_all_data", &[], &[])
                    .await?;
                Ok(b"\"done\"".to_vec())
            })
        },
    )
    .await
    .expect("the end of the step is written");

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_recovered_success(&fx, run).await;
}

/// A declared error rolls the business write back and records the declared
/// failure as the step's outcome.
#[tokio::test]
async fn a_declared_error_rolls_back_the_business_write_and_records_its_declared_outcome() {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        move |mut db_tx| {
            let counted = Arc::clone(&counted);
            Box::pin(async move {
                counted.fetch_add(1, Ordering::SeqCst);
                insert_ledger_row(&mut db_tx).await?;
                Err(DatabaseStepBodyError::Declared {
                    error_code: "APP_DECLARED_ERR".to_owned(),
                    error_message: Some("declined".to_owned()),
                    error_data: None,
                })
            })
        },
    )
    .await
    .expect("the declared error records the failure");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_failed_step(&fx, run, "APP_DECLARED_ERR", SeatEndCode::BodyEnded).await;
}

/// A wake-up cancelled while the database step runs rolls the whole attempt
/// back: no business row, no step and no attempt row. The next wake-up runs
/// the step and commits its one row.
#[tokio::test]
async fn a_wake_up_cancelled_while_the_step_runs_rolls_everything_back_and_the_next_wake_up_runs_the_step(
) {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let cancel = CancellationToken::new();
    let options = DurableRunOptions {
        cancel: cancel.clone(),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let started = Arc::new(Notify::new());
    let canceller = {
        let cancel = cancel.clone();
        let started = Arc::clone(&started);
        tokio::spawn(async move {
            started.notified().await;
            cancel.cancel();
        })
    };
    let runs = Arc::new(AtomicUsize::new(0));
    let report = step_turn(
        Arc::clone(&fx.pool),
        &begun,
        &options,
        database_target(&fx),
        DatabaseStepConfig::default(),
        cancelling_body(Arc::clone(&runs), Arc::clone(&started)),
    )
    .await
    .expect("the cancelled turn returns its report");
    // Before the wait for the canceller, which has no end when the body never told it to start.
    assert!(
        matches!(report.outcome, DurableTurnOutcome::WakeUpTimeLimit { .. }),
        "{:?}",
        report.outcome
    );
    canceller.await.expect("the canceller finishes");
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(ledger_rows(&fx).await, 0);
    assert_no_step_writes(&fx, run).await;

    let next = next_claim_after_fault(&fx, &begun).await;
    let recovered = step_turn(
        Arc::clone(&fx.pool),
        &next,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        inserting_body(Arc::clone(&runs)),
    )
    .await
    .expect("the next wake-up runs the step");
    assert!(
        matches!(recovered.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        recovered.outcome
    );
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_recovered_success(&fx, run).await;
}

/// A database step whose connection is cut in its body commits nothing: the
/// statement after the cut fails, the transaction is lost, and the turn ends
/// with the transient failure: no app row, no task run, no step. The next
/// wake-up of the run runs the step again, and its SQL commits once, at
/// attempt 1: the lost transaction used no attempt.
#[tokio::test]
async fn a_database_step_whose_connection_is_cut_in_its_body_commits_nothing_and_runs_again_in_the_next_wake_up(
) {
    let fx = Arc::new(DurableFixture::new().await);
    create_ledger(&fx).await;
    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let proxied = Arc::new(crate::broker::pools::core_pool_for_test_url(
        &proxy.proxy_url_for(fx.db.url()),
    ));
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let through_proxy = DatabaseStepTarget {
        pool: Arc::clone(&proxied),
        app_database: AppDatabaseName::parse("main_db").expect("the app database name"),
        ids: crate::client::IdClock::Wall,
    };
    let cut = step_turn(
        Arc::clone(&proxied),
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        through_proxy,
        DatabaseStepConfig::default(),
        {
            let proxy = Arc::clone(&proxy);
            move |mut db_tx| {
                let proxy = Arc::clone(&proxy);
                Box::pin(async move {
                    insert_ledger_row(&mut db_tx).await?;
                    proxy.cut_connections();
                    db_tx.execute_sql("after", "SELECT 1", &[], &[]).await?;
                    Ok(b"\"done\"".to_vec())
                })
            }
        },
    )
    .await;
    assert!(
        cut.is_err(),
        "the turn ends with the lost transaction: {cut:?}"
    );
    proxy.restore_connections();
    assert_eq!(ledger_rows(&fx).await, 0, "nothing committed");
    assert_no_step_writes(&fx, run).await;
    let next = next_claim_after_fault(&fx, &begun).await;
    let again = step_turn(
        Arc::clone(&fx.pool),
        &next,
        &DurableRunOptions::for_test_url(fx.db.url()),
        database_target(&fx),
        DatabaseStepConfig::default(),
        move |mut db_tx| {
            Box::pin(async move {
                insert_ledger_row(&mut db_tx).await?;
                Ok(b"\"done\"".to_vec())
            })
        },
    )
    .await
    .expect("the next wake-up runs");
    assert!(
        matches!(again.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        again.outcome
    );
    assert_recovered_success(&fx, run).await;
    proxied.close();
}
