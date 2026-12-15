//! Tests of the claim fence of the durable engine: a wake-up that lost its
//! claim, or that another wake-up replaced, writes nothing; a stale and a
//! live wake-up commit a database step once; the facts of inline and
//! database step attempts. Each test runs the engine's production path
//! (`run_durable_wake_up`) on PostgreSQL; a claim is stolen by the SQL of
//! [`steal_the_claim`], as another worker's claim of the run would take it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::oneshot;
use uuid::Uuid;

use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::catalog::{AttemptEndedBy, SeatEndCode, WorkflowRunState};
use crate::core::config::app_databases::AppDatabaseName;
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The longest that one side of the two-session database step test waits
/// for the other.
const SIDE_WAIT: Duration = Duration::from_secs(20);

/// How long the live wake-up holds the lock of its database step before it
/// commits, so that the stale wake-up's step waits behind it.
const LIVE_HOLD: Duration = Duration::from_millis(300);

/// Steals the claim of the begun wake-up of `run`, as a later claim of
/// another worker takes it: the run's wake-up generation and the claim
/// generation of its entry become a new generation. Returns that
/// generation. Every write of the wake-up of the older generation is
/// fenced out by it.
pub(super) async fn steal_the_claim(fx: &DurableFixture, run: Uuid) -> i64 {
    let client = fx.db.client();
    let generation: i64 = client
        .query_one("SELECT nextval('horsies.horsies_claim_generation')", &[])
        .await
        .expect("take a generation")
        .get(0);
    let runs = client
        .execute(
            "UPDATE horsies.horsies_workflow_runs SET wake_up_generation = $2 \
             WHERE id = $1 AND wake_up_state = 2",
            &[&run, &generation],
        )
        .await
        .expect("raise the wake-up generation of the run");
    let entries = client
        .execute(
            "UPDATE horsies.horsies_wake_up_queue SET claim_generation = $2 \
             WHERE workflow_run_id = $1 AND state = 2",
            &[&run, &generation],
        )
        .await
        .expect("raise the claim generation of the entry");
    assert_eq!((runs, entries), (1, 1), "the wake-up of {run} was begun");
    generation
}

/// The counts of the step rows, task runs, task run ends and superseded
/// attempts of `run`, and its state code.
async fn written_by(fx: &DurableFixture, run: Uuid) -> (i64, i64, i64, i64, i16) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT \
                 (SELECT count(*) FROM horsies.horsies_workflow_run_steps WHERE workflow_run_id = $1), \
                 (SELECT count(*) FROM horsies.horsies_task_runs WHERE workflow_run_id = $1), \
                 (SELECT count(*) FROM horsies.horsies_task_run_ends e \
                  JOIN horsies.horsies_task_runs r ON r.id = e.task_run_id WHERE r.workflow_run_id = $1), \
                 (SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts s \
                  JOIN horsies.horsies_task_runs r ON r.id = s.task_run_id WHERE r.workflow_run_id = $1), \
                 (SELECT state FROM horsies.horsies_workflow_runs WHERE id = $1)",
            &[&run],
        )
        .await
        .expect("read what the run wrote");
    (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
}

/// An inline step whose wake-up lost its claim while its body ran stops at
/// its next check, the end of its attempt: the end is refused by the
/// fence, nothing of it is written (no task run end, no superseded row),
/// the live facts of the attempt stay on the step for the wake-up that owns
/// the run, and the turn ends `LostClaim`.
#[tokio::test]
async fn an_inline_step_whose_wake_up_lost_its_claim_stops_at_its_next_check_and_writes_nothing() {
    let fx = Arc::new(DurableFixture::new().await);
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let thief = Arc::clone(&fx);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _step = ctx
                    .inline_step(
                        "work.inline",
                        b"{}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        move |_input| {
                            let thief = Arc::clone(&thief);
                            async move {
                                let _generation = steal_the_claim(&thief, run).await;
                                Ok(b"\"done\"".to_vec())
                            }
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs");

    assert_eq!(report.outcome, DurableTurnOutcome::LostClaim);
    let (steps, task_runs, ends, superseded, _state) = written_by(&fx, run).await;
    assert_eq!((steps, task_runs, ends, superseded), (1, 1, 0, 0));
    let live: Option<i64> = fx
        .db
        .client()
        .query_one(
            "SELECT inline_attempt_claim_generation FROM horsies.horsies_workflow_run_steps \
             WHERE workflow_run_id = $1 AND state = 3",
            &[&run],
        )
        .await
        .expect("read the started step")
        .get(0);
    assert_eq!(live, Some(begun.claim_generation), "the live facts stay");
}

/// Runs one wake-up turn of `begun` whose body first steals its own claim,
/// then does `after` (a frontier of a queued task step, or the end).
async fn turn_after_a_stolen_claim(
    fx: &Arc<DurableFixture>,
    begun: &BegunWakeUp,
    after: AfterTheSteal,
) -> DurableTurnOutcome {
    let thief = Arc::clone(fx);
    let run = begun.workflow_run_id;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _generation = steal_the_claim(&thief, run).await;
                match after {
                    AfterTheSteal::Frontier => {
                        let _step = ctx
                            .run_task(DurableTaskRequest::new("work.echo", b"{}".to_vec()))
                            .await?;
                    }
                    AfterTheSteal::End => {}
                }
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs");
    report.outcome
}

/// What the body of a replaced wake-up writes after its claim was stolen.
#[derive(Debug, Clone, Copy)]
enum AfterTheSteal {
    /// The frontier of a queued task step.
    Frontier,
    /// The end of the run.
    End,
}

/// A wake-up that another claim replaced while it ran writes nothing: the
/// frontier of its next step is refused (no step row, no task run), and so
/// is its end (the run stays active); each turn ends `LostClaim`.
#[tokio::test]
async fn a_frontier_and_an_end_of_a_replaced_wake_up_are_refused_and_write_nothing() {
    let fx = Arc::new(DurableFixture::new().await);
    for after in [AfterTheSteal::Frontier, AfterTheSteal::End] {
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        assert_eq!(begun.workflow_run_id, run);

        let outcome = turn_after_a_stolen_claim(&fx, &begun, after).await;

        assert_eq!(outcome, DurableTurnOutcome::LostClaim, "{after:?}");
        let (steps, task_runs, ends, _, state) = written_by(&fx, run).await;
        assert_eq!((steps, task_runs, ends), (0, 0, 0), "{after:?}");
        assert_eq!(state, WorkflowRunState::Active.to_db_code(), "{after:?}");
    }
}

/// The task target of the database steps of the fixture.
fn database_target(fx: &DurableFixture) -> DatabaseStepTarget {
    DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").expect("the app database name"),
        ids: crate::client::IdClock::Wall,
    }
}

/// Creates the app table of the database step tests.
async fn create_ledger(fx: &DurableFixture) {
    fx.db
        .client()
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .expect("create the app table");
}

/// The rows of the app table.
async fn ledger_rows(fx: &DurableFixture) -> i64 {
    fx.db
        .client()
        .query_one("SELECT count(*) FROM app_ledger", &[])
        .await
        .expect("count the app rows")
        .get(0)
}

/// A database step of a wake-up that lost its claim commits nothing: its
/// transaction checks the fence of the run before the body, finds the
/// stolen claim and rolls back; the body never runs, the app table stays
/// empty, no task run or step is written, and the turn ends `LostClaim`.
#[tokio::test]
async fn a_database_step_of_a_wake_up_that_lost_its_claim_rolls_back_its_sql_and_its_step() {
    let fx = Arc::new(DurableFixture::new().await);
    create_ledger(&fx).await;
    let target = database_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let thief = Arc::clone(&fx);
    let bodies = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&bodies);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _generation = steal_the_claim(&thief, run).await;
                let _step = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"{}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        |mut db_tx| {
                            let counted = Arc::clone(&counted);
                            Box::pin(async move {
                                let _ran = counted.fetch_add(1, Ordering::SeqCst);
                                db_tx
                                    .execute_sql(
                                        "ledger",
                                        "INSERT INTO app_ledger VALUES (1, 'stale')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                Ok(b"\"done\"".to_vec())
                            })
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs");

    assert_eq!(report.outcome, DurableTurnOutcome::LostClaim);
    assert_eq!(bodies.load(Ordering::SeqCst), 0, "the body never ran");
    assert_eq!(ledger_rows(&fx).await, 0);
    let (steps, task_runs, ends, superseded, _) = written_by(&fx, run).await;
    assert_eq!((steps, task_runs, ends, superseded), (0, 0, 0, 0));
}

/// Runs the turn of `begun` whose body runs one database step that inserts
/// the row of `side`. The stale side tells that its body began (its begin
/// passed), then waits before its step; the live side tells when its step's
/// body runs, inside the step's transaction, then holds [`LIVE_HOLD`].
async fn database_step_turn(
    fx: &Arc<DurableFixture>,
    begun: BegunWakeUp,
    side: StepSide,
) -> DurableTurnOutcome {
    let target = database_target(fx);
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let (sql, mut tell) = match side {
                    StepSide::Stale { began, go } => {
                        let _sent = began.send(());
                        tokio::time::timeout(SIDE_WAIT, go)
                            .await
                            .expect("go in time")
                            .expect("go");
                        (STALE_ROW, None)
                    }
                    StepSide::Live(holding) => (LIVE_ROW, Some(holding)),
                };
                let _step = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"{}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        move |mut db_tx| {
                            let told = tell.take();
                            Box::pin(async move {
                                db_tx.execute_sql("ledger", sql, &[], &[]).await?;
                                if let Some(holding) = told {
                                    let _sent = holding.send(());
                                    tokio::time::sleep(LIVE_HOLD).await;
                                }
                                Ok(b"\"done\"".to_vec())
                            })
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs");
    report.outcome
}

/// The side of a database step turn.
enum StepSide {
    /// Tells `began` when its body runs, then waits for `go` before its
    /// step.
    Stale {
        began: oneshot::Sender<()>,
        go: oneshot::Receiver<()>,
    },
    /// Tells the sender when its step's body runs.
    Live(oneshot::Sender<()>),
}

/// The row of the stale side.
const STALE_ROW: &str = "INSERT INTO app_ledger (id, label) VALUES (1, 'stale')";

/// The row of the live side.
const LIVE_ROW: &str = "INSERT INTO app_ledger (id, label) VALUES (1, 'live')";

/// A stale and a live wake-up of one run reach the same database step, in
/// a forced order: the stale wake-up passed its begin, then another claim
/// replaced it, and the live wake-up's step holds the lock of the run when
/// the stale wake-up's step starts. The stale step waits for that lock,
/// then finds the fence moved and rolls back; the live step commits: the
/// SQL of the step commits once, and only the live turn completes the run.
#[tokio::test]
async fn a_stale_and_a_live_wake_up_on_one_database_step_commit_its_sql_once() {
    let fx = Arc::new(DurableFixture::new().await);
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let stale = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (began, began_wait) = oneshot::channel();
    let (go, go_wait) = oneshot::channel();
    let (holding, holding_wait) = oneshot::channel();
    let stale_side = StepSide::Stale { began, go: go_wait };
    let stale_turn = tokio::spawn({
        let fx = Arc::clone(&fx);
        let stale = stale.clone();
        async move { database_step_turn(&fx, stale, stale_side).await }
    });
    tokio::time::timeout(SIDE_WAIT, began_wait)
        .await
        .expect("the stale body runs in time")
        .expect("the stale body tells");
    let live = BegunWakeUp {
        claim_generation: steal_the_claim(&fx, run).await,
        ..stale
    };
    let live_turn = tokio::spawn({
        let fx = Arc::clone(&fx);
        async move { database_step_turn(&fx, live, StepSide::Live(holding)).await }
    });
    tokio::time::timeout(SIDE_WAIT, holding_wait)
        .await
        .expect("the live step runs in time")
        .expect("the live step tells");
    let _sent = go.send(());

    let live_outcome = live_turn.await.expect("the live turn ends");
    let stale_outcome = stale_turn.await.expect("the stale turn ends");
    assert!(
        matches!(live_outcome, DurableTurnOutcome::Completed { .. }),
        "{live_outcome:?}"
    );
    assert_eq!(stale_outcome, DurableTurnOutcome::LostClaim);
    let label: String = fx
        .db
        .client()
        .query_one("SELECT string_agg(label, ',') FROM app_ledger", &[])
        .await
        .expect("read the app rows")
        .get(0);
    assert_eq!(
        label, "live",
        "the step's SQL committed once, by the live wake-up"
    );
}

/// The facts of the attempt row of the step `step_seq` of `run`: worker,
/// claim generation, claim time, begin time, attempt, claims, ended by and
/// seat end.
async fn attempt_facts(
    fx: &DurableFixture,
    run: Uuid,
    step_seq: i32,
) -> (i32, i64, DateTime<Utc>, DateTime<Utc>, i16, i16, i16, i16) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT e.worker_id, e.claim_generation, e.claimed_at, e.began_at, e.final_attempt, \
                    e.claims, e.ended_by, e.ended_how \
             FROM horsies.horsies_task_run_ends e \
             JOIN horsies.horsies_task_runs r ON r.id = e.task_run_id \
             WHERE r.workflow_run_id = $1 AND r.step_seq = $2",
            &[&run, &step_seq],
        )
        .await
        .expect("read the attempt");
    (
        row.get(0),
        row.get(1),
        row.get(2),
        row.get(3),
        row.get(4),
        row.get(5),
        row.get(6),
        row.get(7),
    )
}

/// Runs one turn of `begun` whose body runs an inline step and then a
/// database step that inserts one app row, and completes.
async fn inline_and_database_step_turn(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
) -> DurableWakeUpReport {
    let target = database_target(fx);
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        move |ctx| {
            Box::pin(async move {
                let _inline = ctx
                    .inline_step(
                        "work.inline",
                        b"{}".to_vec(),
                        InlineStepConfig::default(),
                        &[],
                        |_input| async { Ok(b"\"inline\"".to_vec()) },
                    )
                    .await?;
                let _database = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"{}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        |mut db_tx| {
                            Box::pin(async move {
                                db_tx
                                    .execute_sql(
                                        "ledger",
                                        "INSERT INTO app_ledger VALUES (1, 'one')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                Ok(b"\"database\"".to_vec())
                            })
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
    .expect("the turn runs")
}

/// The attempts of an inline step and of a database step record the facts
/// of the wake-up that ran them: its worker, its claim generation, the
/// claim time of its entry, a begin no earlier than that claim, attempt 1,
/// one claim, ended by the worker, seat end 19.
#[tokio::test]
async fn inline_and_database_step_attempts_record_the_worker_generation_claim_begin_and_attempt_of_their_wake_up(
) {
    let fx = Arc::new(DurableFixture::new().await);
    create_ledger(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let claimed_at: DateTime<Utc> = fx
        .db
        .client()
        .query_one(
            "SELECT claimed_at FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the claim of the entry")
        .get(0);
    let report = inline_and_database_step_turn(&fx, &begun).await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    for step_seq in [1, 2] {
        let (worker, generation, claim, began, attempt, claims, ended_by, ended_how) =
            attempt_facts(&fx, run, step_seq).await;
        assert_eq!(worker, fx.ids.worker_id, "step {step_seq}");
        assert_eq!(generation, begun.claim_generation, "step {step_seq}");
        assert_eq!(claim, claimed_at, "step {step_seq}");
        assert!(began >= claimed_at, "step {step_seq}: {began} {claimed_at}");
        assert_eq!((attempt, claims), (1, 1), "step {step_seq}");
        assert_eq!(
            ended_by,
            AttemptEndedBy::Worker.to_db_code(),
            "step {step_seq}"
        );
        assert_eq!(
            ended_how,
            SeatEndCode::BodyEnded.to_db_code(),
            "step {step_seq}"
        );
    }
}

/// The batch of the lease expiry pass of the claimed step test.
const LEASE_EXPIRY_BATCH: i32 = 64;

/// The claim lease of the claimed step test; the test clock passes it.
const STEP_CLAIM_LEASE: Duration = Duration::from_secs(30);

/// The state, worker, attempt and claims of the entry of the one task run
/// of `run`, and whether it began.
async fn step_entry(fx: &DurableFixture, run: Uuid) -> (i16, Option<i32>, i16, i16, bool) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT q.state, q.worker_id, q.attempt, q.claims, q.begun_at IS NOT NULL \
             FROM horsies.horsies_attempt_queue q \
             JOIN horsies.horsies_task_runs r ON r.id = q.task_run_id WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the step entry");
    (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
}

/// Runs one turn of a new wake-up of `run` whose body runs the queued step
/// `work.echo` and completes with its output.
async fn queued_step_turn(fx: &DurableFixture) -> DurableTurnOutcome {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let step = ctx
                    .run_task(DurableTaskRequest::new("work.echo", b"{}".to_vec()))
                    .await?;
                match step {
                    DurableStepOutcome::Succeeded(output) => {
                        Ok(DurableBodyResult::Completed(output))
                    }
                    other @ (DurableStepOutcome::Failed { .. }
                    | DurableStepOutcome::Cancelled { .. }
                    | DurableStepOutcome::Released { .. }) => panic!("the step ended {other:?}"),
                }
            })
        },
    )
    .await
    .expect("the turn runs");
    report.outcome
}

/// Claims the step entry of the fixture's task route with the claim lease
/// [`STEP_CLAIM_LEASE`], as the fixture's worker.
async fn claim_the_step(fx: &DurableFixture) {
    let claimed = crate::broker::claims::claim_attempts(
        &fx.pool,
        StatementLog::Off,
        &crate::broker::claims::ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![crate::broker::claims::ClaimRouteInput {
                route_id: fx.task_route_id,
                queue_id: fx.queue_id,
                queue_priority: 50,
                execution_mode: crate::broker::registries::ExecutionMode::Isolated,
            }],
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: STEP_CLAIM_LEASE,
            skipped_task_name_ids: crate::broker::claims::SkippedTaskNameIds::none(),
        },
    )
    .await
    .expect("claim the step");
    assert_eq!(claimed.claimed.len(), 1);
}

/// A durable queued step follows the crash rule of a task: its entry,
/// claimed by a worker that stops renewing it, returns to waiting at the
/// lease expiry pass with no attempt used (no begin, attempt 1, its claim
/// count kept, no superseded row); the next claim runs it, and the next
/// wake-up reads its success. One registered worker of the fixture makes
/// both claims; the claim lease passes on the test clock.
#[tokio::test]
async fn a_durable_step_claimed_by_a_worker_that_stops_renewing_returns_to_waiting_and_its_next_claim_runs_it(
) {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    assert!(
        matches!(
            queued_step_turn(&fx).await,
            DurableTurnOutcome::Suspend { .. }
        ),
        "the first wake-up suspends at its step"
    );
    claim_the_step(&fx).await;
    let _advanced = fx
        .db
        .client()
        .execute(
            "SELECT horsies.horsies_test_clock_advance(interval '31 seconds')",
            &[],
        )
        .await
        .expect("pass the claim lease");

    let returned = crate::broker::expiry_and_orphans::run_lease_expiry_pass(
        &fx.pool,
        StatementLog::Off,
        crate::broker::expiry_and_orphans::PassBatchSize::try_from(LEASE_EXPIRY_BATCH)
            .expect("positive batch"),
    )
    .await
    .expect("the lease expiry pass runs");

    assert_eq!(returned, 1);
    assert_eq!(step_entry(&fx, run).await, (1, None, 1, 1, false));
    let _ended = fx.complete_one_queued_task(b"\"done\"").await;
    assert!(
        matches!(
            queued_step_turn(&fx).await,
            DurableTurnOutcome::Completed { .. }
        ),
        "the next wake-up reads the step's success"
    );
    let (final_attempt, claims, superseded): (Option<i16>, Option<i16>, i64) = {
        let row = fx
            .db
            .client()
            .query_one(
                "SELECT e.final_attempt, e.claims, \
                     (SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts s \
                      WHERE s.task_run_id = e.task_run_id) \
                 FROM horsies.horsies_task_run_ends e \
                 JOIN horsies.horsies_task_runs r ON r.id = e.task_run_id WHERE r.workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the step end");
        (row.get(0), row.get(1), row.get(2))
    };
    assert_eq!((final_attempt, claims, superseded), (Some(1), Some(2), 0));
}

/// Runs one turn of `begun` on `pool` whose body runs one database step on
/// `target` that inserts its row, then cuts the connections of `proxy`
/// (when given) inside the step, then runs one more statement; the run
/// completes when the step ends.
async fn database_step_with_a_cut(
    pool: Arc<crate::db::CorePool>,
    database_url: &str,
    begun: &BegunWakeUp,
    target: DatabaseStepTarget,
    proxy: Option<Arc<crate::worker::task_path_fault_tests::TaskFaultProxy>>,
) -> Result<DurableWakeUpReport, crate::broker::error::BrokerError> {
    run_durable_wake_up(
        pool,
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(database_url),
        move |ctx| {
            Box::pin(async move {
                let _step = ctx
                    .database_step(
                        &target,
                        "work.db",
                        b"{}".to_vec(),
                        DatabaseStepConfig::default(),
                        &[],
                        move |mut db_tx| {
                            let proxy = proxy.clone();
                            Box::pin(async move {
                                db_tx
                                    .execute_sql(
                                        "ledger",
                                        "INSERT INTO app_ledger VALUES (1, 'once')",
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                if let Some(proxy) = proxy {
                                    proxy.cut_connections();
                                }
                                db_tx.execute_sql("after", "SELECT 1", &[], &[]).await?;
                                Ok(b"\"done\"".to_vec())
                            })
                        },
                    )
                    .await?;
                Ok(DurableBodyResult::Completed(b"{}".to_vec()))
            })
        },
    )
    .await
}

/// A database step whose connection is cut in its body commits nothing:
/// the statement after the cut fails, the transaction is lost, and the
/// turn ends with the transient failure: no app row, no task run, no step.
/// The next wake-up of the run (a later claim, on a connection that is not
/// cut) runs the step again, and its SQL commits once, at attempt 1: the
/// lost transaction used no attempt.
#[tokio::test]
async fn a_database_step_whose_connection_is_cut_in_its_body_commits_nothing_and_runs_again_in_the_next_wake_up(
) {
    let fx = Arc::new(DurableFixture::new().await);
    create_ledger(&fx).await;
    let proxy = Arc::new(
        crate::worker::task_path_fault_tests::TaskFaultProxy::start_for_url(fx.db.url()).await,
    );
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

    let cut = database_step_with_a_cut(
        Arc::clone(&proxied),
        fx.db.url(),
        &begun,
        through_proxy,
        Some(Arc::clone(&proxy)),
    )
    .await;

    assert!(
        cut.is_err(),
        "the turn ends with the lost transaction: {cut:?}"
    );
    proxy.restore_connections();
    assert_eq!(ledger_rows(&fx).await, 0, "nothing committed");
    let (steps, task_runs, ends, _, _) = written_by(&fx, run).await;
    assert_eq!((steps, task_runs, ends), (0, 0, 0));
    let next = BegunWakeUp {
        claim_generation: steal_the_claim(&fx, run).await,
        ..begun
    };
    let again = database_step_with_a_cut(
        Arc::clone(&fx.pool),
        fx.db.url(),
        &next,
        database_target(&fx),
        None,
    )
    .await
    .expect("the next wake-up runs");
    assert!(
        matches!(again.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        again.outcome
    );
    assert_eq!(ledger_rows(&fx).await, 1, "the step's SQL committed once");
    let (_, _, ends, superseded, _) = written_by(&fx, run).await;
    assert_eq!((ends, superseded), (1, 0), "attempt 1 ended the step");
    proxied.close();
}
