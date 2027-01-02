//! Tests of `durable::step_attempt_tests` that use the layer worker.

use perennial_core_durable::durable::frontier::{run_durable_wake_up, DurableRunOptions};
use perennial_core_durable::durable::inline_step::InlineStepConfig;
use perennial_core_durable::durable::started_step_tests::cancel;
use perennial_core_durable::durable::tests::DurableFixture;
use perennial_core_durable::durable::wake_up::EngineStopCause;
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::proxy_pools::warm_plaintext_proxy_pool;
use perennial_core_durable::durable_test_support::step_attempts::{
    hosted_alone, long_wake_up, pass_a_minute, retry_in_a_minute, step_end_hook, step_run_end,
    turn, InlineBodyEnd, StepRunEnd,
};
use perennial_core_durable::host::running_body::run_work::run_cancel_signal;
use perennial_core_durable::host::running_body::wake_up_host::{
    PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpControlSignal, WakeUpHost,
};
use perennial_core_durable::host::running_body::wake_up_report::WakeUpCancelCause;
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, SeatEndCode};
use perennial_core_model::core::declarations::HookTargetSpec;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::run_counters::counters_now_join;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::step_values::step_values;
use perennial_core_store::workflow_engine::stored_run::DurableStepState;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use uuid::Uuid;

/// The seat end of a wake-up that a failed database call ended, for a cause
/// that may clear.
const DATABASE_FAILURE: SeatEndCode = SeatEndCode::DatabaseCallFailed;

/// The counters of `run` after its one step ended: its open steps, its failed
/// steps, the ranks between the one of the step and the next one, and the
/// hook runs that the step started.
async fn counters_after_the_step(fx: &DurableFixture, run: Uuid) -> (i32, i32, i32, i64) {
    let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
    let row = fx
        .db
        .client()
        .query_one(
            &format!(
                "SELECT counters_now.open_steps, r.failed_steps, \
                     counters_now.next_ended_rank - s.ended_rank, \
                     (SELECT count(*) FROM perennial.perennial_task_runs h WHERE h.origin = 5) \
                 FROM perennial.perennial_workflow_runs r {counters_now} \
                 JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id \
                 WHERE r.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("read the counters of the run");
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

/// Runs a wake-up whose inline step has `config` and the end hooks `hooks`.
/// Its body arms `fault`, which the write of its own end meets first, and then
/// ends by `body`.
async fn turn_with_a_fault_at_the_end_write(
    fx: &DurableFixture,
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFaultRule,
    body: InlineBodyEnd,
    config: InlineStepConfig,
    hooks: Vec<HookTargetSpec>,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = warm_plaintext_proxy_pool(proxy, fx.db.url()).await;
    let proxy = Arc::clone(proxy);
    run_durable_wake_up(
        pool,
        StatementLog::Off,
        &begun,
        &long_wake_up(fx),
        move |ctx| {
            Box::pin(async move {
                let input = b"{}".to_vec();
                let _step = ctx
                    .inline_step("work.inline", input, config, &hooks, move |_input| {
                        let proxy = Arc::clone(&proxy);
                        async move {
                            proxy.arm(fault);
                            body.result()
                        }
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .map(|report| report.outcome)
}

/// The first write of the end of an inline attempt loses its connection,
/// before the server committed it or after (its reply is lost): the wake-up
/// writes the end again, and the record holds the end, its counters and its
/// hook run once.
#[tokio::test]
async fn an_inline_end_that_lost_its_connection_is_written_again_and_recorded_once() {
    for fault in [
        WireFaultRule::ResetBeforeNextCommitSend,
        WireFaultRule::ResetOnNextCommitReply,
    ] {
        for body in [InlineBodyEnd::Returns, InlineBodyEnd::Fails] {
            let fx = DurableFixture::new().await;
            let run = fx.start_parent(b"{}").await;
            let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);

            let config = InlineStepConfig::default();
            let hooks = Vec::from(step_end_hook("work.echo"));
            let outcome =
                turn_with_a_fault_at_the_end_write(&fx, &proxy, fault, body, config, hooks).await;

            assert!(
                matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
                "{fault:?} {body:?}: the end is written again: {outcome:?}"
            );
            let (lost_replies, lost_commits, _silenced) = proxy.fired();
            assert_eq!(lost_replies + lost_commits, 1, "{fault:?} {body:?}");
            let expected = match body {
                InlineBodyEnd::Returns => StepRunEnd::of_first_attempt(
                    RunEndKind::Completed,
                    SeatEndCode::BodyEnded,
                    None,
                ),
                InlineBodyEnd::Fails => StepRunEnd::of_first_attempt(
                    RunEndKind::Failed,
                    SeatEndCode::BodyEnded,
                    Some("FLAKY"),
                ),
            };
            assert_eq!(
                step_run_end(&fx, run).await,
                Some(expected),
                "{fault:?} {body:?}"
            );
            assert_eq!(
                counters_after_the_step(&fx, run).await,
                (0, body.failed_steps(), 1, 1),
                "{fault:?} {body:?}: open steps, failed steps, ranks, hook runs"
            );
        }
    }
}

/// What the record holds of a run whose one step waits for its next attempt.
#[derive(Debug, PartialEq, Eq)]
struct RunThatWaitsForARetry {
    step_state: i16,
    /// The live facts of an attempt that the step row holds, of its three.
    live_facts: i32,
    superseded_attempts: i64,
    open_steps: i32,
    failed_steps: i32,
    next_ended_rank: i32,
    step_values: i64,
}

/// Reads `run`, which has one step.
async fn run_that_waits_for_a_retry(fx: &DurableFixture, run: Uuid) -> RunThatWaitsForARetry {
    let row = fx
        .db
        .client()
        .query_one(
            concat!(
                "SELECT s.state, \
                 num_nonnulls(s.inline_attempt_claimed_at, s.inline_attempt_began_at, \
                     s.inline_attempt_claim_generation), \
                 (SELECT count(*) FROM perennial.perennial_task_runs t \
                  JOIN perennial.perennial_task_run_superseded_attempts a \
                    ON a.task_run_id = t.id AND a.retention_class_id = t.retention_class_id \
                  WHERE t.workflow_run_id = r.id), \
                 r.open_steps, r.failed_steps, r.next_ended_rank, \
                 (SELECT count(*) FROM ",
                step_values!(),
                " o WHERE o.workflow_run_id = r.id) \
             FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id \
             WHERE r.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("read the run that waits for a retry");
    RunThatWaitsForARetry {
        step_state: row.get(0),
        live_facts: row.get(1),
        superseded_attempts: row.get(2),
        open_steps: row.get(3),
        failed_steps: row.get(4),
        next_ended_rank: row.get(5),
        step_values: row.get(6),
    }
}

/// The first write of the end of an inline attempt that leaves a retry loses
/// its connection, before the server committed it or after (its reply is lost):
/// the wake-up writes the end again and waits for the next attempt, and the
/// record holds one superseded attempt and a step that is still open.
#[tokio::test]
async fn an_inline_end_with_a_retry_that_lost_its_connection_is_written_again_and_leaves_one_retry()
{
    for fault in [
        WireFaultRule::ResetBeforeNextCommitSend,
        WireFaultRule::ResetOnNextCommitReply,
    ] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
        let config = InlineStepConfig {
            retry: retry_in_a_minute(),
            ..InlineStepConfig::default()
        };
        let fails = InlineBodyEnd::Fails;

        let outcome =
            turn_with_a_fault_at_the_end_write(&fx, &proxy, fault, fails, config, Vec::new()).await;

        assert!(
            matches!(
                outcome,
                Ok(DurableTurnOutcome::Suspend {
                    next_due_at: Some(_),
                    ..
                })
            ),
            "{fault:?}: the function waits for the next attempt: {outcome:?}"
        );
        let (lost_replies, lost_commits, _silenced) = proxy.fired();
        assert_eq!(lost_replies + lost_commits, 1, "{fault:?}");
        assert_eq!(
            run_that_waits_for_a_retry(&fx, run).await,
            RunThatWaitsForARetry {
                step_state: DurableStepState::Started.to_db_code(),
                live_facts: 0,
                superseded_attempts: 1,
                open_steps: 1,
                failed_steps: 0,
                next_ended_rank: 1,
                step_values: 0,
            },
            "{fault:?}"
        );
    }
}

/// Runs a wake-up whose code arms `fault` and then makes the call of an inline
/// step with one retry: the begin of the attempt meets the fault at its commit.
/// The body counts itself in `bodies`, and ends by `body`.
async fn turn_with_a_fault_at_the_begin(
    fx: &DurableFixture,
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFaultRule,
    bodies: &Arc<AtomicUsize>,
    body: InlineBodyEnd,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = warm_plaintext_proxy_pool(proxy, fx.db.url()).await;
    let (proxy, bodies) = (Arc::clone(proxy), Arc::clone(bodies));
    run_durable_wake_up(
        pool,
        StatementLog::Off,
        &begun,
        &long_wake_up(fx),
        move |ctx| {
            Box::pin(async move {
                let config = InlineStepConfig {
                    retry: retry_in_a_minute(),
                    ..InlineStepConfig::default()
                };
                proxy.arm(fault);
                let _step = ctx
                    .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                        let _before = bodies.fetch_add(1, Ordering::SeqCst);
                        async move { body.result() }
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .map(|report| report.outcome)
}

/// The commit of the begin of an inline attempt loses its connection, before the
/// server got it or after (its reply is lost): the wake-up begins the same attempt
/// again, and its body runs once. It is so for the first attempt of a step and for
/// its retry.
#[tokio::test]
async fn an_inline_begin_that_lost_its_connection_is_sent_again_and_its_body_runs_once() {
    for fault in [
        WireFaultRule::ResetBeforeNextCommitSend,
        WireFaultRule::ResetOnNextCommitReply,
    ] {
        for attempt in [1_i16, 2] {
            let fx = DurableFixture::new().await;
            let run = fx.start_parent(b"{}").await;
            let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
            let bodies = Arc::new(AtomicUsize::new(0));
            if attempt == 2 {
                let (none, fails) = (WireFaultRule::PassThrough, InlineBodyEnd::Fails);
                let first = turn_with_a_fault_at_the_begin(&fx, &proxy, none, &bodies, fails).await;
                assert!(
                    matches!(first, Ok(DurableTurnOutcome::Suspend { .. })),
                    "the function waits for the next attempt: {first:?}"
                );
                pass_a_minute(&fx).await;
                bodies.store(0, Ordering::SeqCst);
            }

            let returns = InlineBodyEnd::Returns;
            let outcome =
                turn_with_a_fault_at_the_begin(&fx, &proxy, fault, &bodies, returns).await;

            assert!(
                matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
                "{fault:?} attempt {attempt}: the begin is sent again: {outcome:?}"
            );
            let (lost_replies, lost_commits, _silenced) = proxy.fired();
            assert_eq!(
                lost_replies + lost_commits,
                1,
                "{fault:?} attempt {attempt}"
            );
            assert_eq!(
                bodies.load(Ordering::SeqCst),
                1,
                "{fault:?} attempt {attempt}: the runs of the body"
            );
            assert_eq!(
                step_run_end(&fx, run).await,
                Some(StepRunEnd {
                    final_attempt: Some(attempt),
                    ..StepRunEnd::of_first_attempt(
                        RunEndKind::Completed,
                        SeatEndCode::BodyEnded,
                        None,
                    )
                }),
                "{fault:?} attempt {attempt}"
            );
            assert_eq!(
                counters_after_the_step(&fx, run).await,
                (0, 0, 1, 0),
                "{fault:?} attempt {attempt}: open steps, failed steps, ranks, hook runs"
            );
        }
    }
}

/// Runs the engine of `begun` in the turn `context` of its host. The body of
/// its inline step cuts the database off, has the worker stop through `worker`,
/// and returns at its stop request.
async fn engine_stopped_without_a_database(
    begun: BegunWakeUp,
    options: DurableRunOptions,
    proxy: Arc<TaskFaultProxy>,
    url: String,
    worker: mpsc::Sender<WakeUpControlSignal>,
) -> WakeUpBodyDecision {
    let pool = warm_plaintext_proxy_pool(&proxy, &url).await;
    let report = run_durable_wake_up(pool, StatementLog::Off, &begun, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _step = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let (proxy, worker) = (Arc::clone(&proxy), worker.clone());
                    async move {
                        proxy.cut_connections();
                        worker
                            .send(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
                            .await
                            .expect("the host reads its control channel");
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        signal.cancelled().await;
                        Ok(b"\"done\"".to_vec())
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    match report {
        Err(error) if error.is_retryable() => WakeUpBodyDecision::EngineStopped {
            cause: EngineStopCause::DatabaseCallFailed,
            steps_recorded: 0,
        },
        other => panic!("the end of the inline attempt cannot be written: {other:?}"),
    }
}

/// A worker stops while the body of an inline step runs, and the database
/// cannot be reached when the body returns: the end of the attempt is not written, so
/// the wake-up does not end as a clean yield, and the next wake-up records
/// the end of the attempt and goes on.
#[tokio::test]
async fn a_wake_up_stopped_without_a_database_ends_as_a_database_failure() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off);
    let (worker, mut control) = mpsc::channel(1);

    let hosted = hosted_alone(&begun);
    let _ended = WakeUpHost::run_turn(&hosted, &committer, &mut control, |context| {
        let options = DurableRunOptions {
            wake_up_time_limit: context.remaining_wake_up_time(),
            phase: context.phase.clone(),
            cancel: context.cancel.clone(),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        engine_stopped_without_a_database(
            begun.clone(),
            options,
            Arc::clone(&proxy),
            fx.db.url().to_owned(),
            worker.clone(),
        )
    })
    .await
    .expect("the end of the wake-up is written");

    let ended_how: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the wake-up has its record")
        .get(0);
    assert_eq!(
        ended_how,
        DATABASE_FAILURE.to_db_code(),
        "the wake-up left an attempt in flight, so its end is not a clean one"
    );

    let next = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _stopped = ctx
                .inline_step("work.inline", input, config, &[], |_input| async {
                    Ok(b"\"again\"".to_vec())
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(next, Ok(DurableTurnOutcome::Completed { .. })),
        "the next wake-up records the end of the attempt and goes on: {next:?}"
    );
    let end = step_run_end(&fx, run)
        .await
        .expect("the attempt has its end");
    assert_eq!(end.ended_by, AttemptEndedBy::Recovery.to_db_code());
}
