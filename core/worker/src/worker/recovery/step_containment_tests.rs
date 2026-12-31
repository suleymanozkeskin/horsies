//! Tests of the containment of the steps of a reaper pass: a failed step
//! does not stop the steps after it, a failed unit of a partition step does
//! not stop its other units, and the pass ends early only for a worker stop
//! or a closed pool.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::*;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions};
use perennial_core_store::history::errors::HistoryError;
use perennial_core_store::history::outcomes::{
    AnalyzePassReport, CoveragePassReport, DropPassReport, PartitionUnit, PartitionUnitFailure,
    RangeCloseOutcome, SubStepOutcome,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

const FAIL_EVERY_PASS_PASSES: usize = 3;

fn releaser_of(fx: &TaskSendFixture) -> TaskEndDeadWorkerReleaser {
    TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
    )
}

async fn one_pass(
    fx: &TaskSendFixture,
    releaser: &TaskEndDeadWorkerReleaser,
    memory: &mut ReaperPassMemory,
    stop: &CancellationToken,
) -> ReaperPassReport {
    run_reaper_pass(
        ReaperPassContext {
            main_pool: &fx.core,
            session_pool: &fx.core,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop,
        },
        memory,
        Instant::now(),
        &ReaperPassOptions::default(),
    )
    .await
}

fn failed_steps(report: &ReaperPassReport) -> Vec<RecoveryStep> {
    report
        .failures()
        .into_iter()
        .map(|failure| failure.step)
        .collect()
}

/// A step that fails on every pass (the idle key sweep: the table of the run
/// limit keys is gone) does not stop the steps after it. The partition
/// coverage of the same pass keeps the leaves open: the leaf that a test
/// dropped is created again, on each of the passes.
#[tokio::test]
async fn a_step_that_fails_on_every_pass_does_not_stop_the_steps_after_it() {
    let fx = TaskSendFixture::new().await;
    let releaser = releaser_of(&fx);
    sql::query("ALTER TABLE perennial.perennial_run_limit_keys RENAME TO keys_gone")
        .execute(&fx.pool)
        .await
        .unwrap();
    let mut memory = ReaperPassMemory::new();
    let never_stopped = CancellationToken::new();

    for pass in 0..FAIL_EVERY_PASS_PASSES {
        let leaf = format!("perennial_task_runs_c{}", fx.forever_class);
        sql::query(&format!("DROP TABLE perennial.{leaf}"))
            .execute(&fx.pool)
            .await
            .unwrap();
        let report = one_pass(&fx, &releaser, &mut memory, &never_stopped).await;

        assert_eq!(report.end, PassEnd::Completed, "pass {pass}");
        assert!(
            failed_steps(&report).contains(&RecoveryStep::IdleLimitKeys),
            "pass {pass}: {:?}",
            report.failures()
        );
        assert!(
            matches!(
                report.idle_keys_swept,
                StepOutcome::Failed(BrokerError::Statement(_))
            ),
            "pass {pass}: {:?}",
            report.idle_keys_swept
        );
        let succeeded = report.succeeded_steps();
        for later in [
            RecoveryStep::PartitionCoverage,
            RecoveryStep::PartitionClose,
            RecoveryStep::PartitionDrop,
            RecoveryStep::PartitionAnalyze,
            RecoveryStep::OperationalSweeps,
            RecoveryStep::Relay,
            RecoveryStep::ChangeWaiters,
        ] {
            assert!(
                succeeded.contains(&later),
                "pass {pass}: {later:?} did not run after the failed step: {:?}",
                report.failures()
            );
        }
        let coverage = report
            .partition_maintenance
            .expect_done()
            .coverage
            .expect_done();
        assert!(coverage.class_partitions_created >= 1, "pass {pass}");
        let exists: bool = sql::query_scalar("SELECT to_regclass('perennial.' || $1) IS NOT NULL")
            .bind(leaf)
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        assert!(
            exists,
            "pass {pass}: the coverage step created the leaf again"
        );
    }
}

/// A class whose partition cannot be made does not block the other classes:
/// the coverage pass records the failed class and creates the partition of
/// the class after it.
#[tokio::test]
async fn a_failing_class_does_not_block_another_class_of_the_coverage() {
    let fx = TaskSendFixture::new().await;
    let classes = [fx.period_14d_class, fx.period_30d_class, fx.forever_class];
    let failing = *classes.iter().min().expect("three classes");
    let healthy = *classes.iter().max().expect("three classes");
    sql::query(&format!(
        "ALTER TABLE perennial.perennial_task_runs DETACH PARTITION perennial.perennial_task_runs_c{failing}"
    ))
    .execute(&fx.pool)
    .await
    .unwrap();
    sql::query(&format!(
        "DROP TABLE perennial.perennial_task_run_ends_c{healthy}"
    ))
    .execute(&fx.pool)
    .await
    .unwrap();

    let report =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a class failure is contained");

    assert!(
        report.failures.iter().any(|failure| matches!(
            &failure.unit,
            PartitionUnit::ClassPartition { retention_class_id, table_name }
                if *retention_class_id == failing && *table_name == "perennial_task_runs"
        )),
        "{:?}",
        report.failures
    );
    let healthy_again: bool = sql::query_scalar(&format!(
        "SELECT to_regclass('perennial.perennial_task_run_ends_c{healthy}') IS NOT NULL"
    ))
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(healthy_again, "the class after the failed one was covered");
}

/// A leaf that cannot be made (a view holds its name) does not block the
/// other leaves: the leaves of the same window and of the later windows are
/// made.
#[tokio::test]
async fn a_failing_leaf_does_not_block_the_other_leaves_of_the_coverage() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    // The fixture copies a database that can be older than this day (a test process that runs
    // over midnight UTC): its first leaf is no leaf of the coverage then.
    let _later = fx.advance_clock(Duration::from_secs(24 * 60 * 60)).await;
    fx.ensure_coverage_now().await;
    let leaf_of_now: String = sql::query_scalar(
        "SELECT perennial.perennial_task_fact_leaf_name('perennial_task_runs', $1, $2)",
    )
    .bind(class)
    .bind(fx.mint_id_at_db_now().await)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let parent = format!("perennial_task_runs_c{class}");
    let leaves: Vec<String> = sql::query_scalar::<String>(
        "SELECT c.relname::text FROM pg_inherits i \
         JOIN pg_class c ON c.oid = i.inhrelid \
         JOIN pg_class p ON p.oid = i.inhparent \
         WHERE p.relname = $1 AND c.relname >= $2 ORDER BY c.relname",
    )
    .bind(parent)
    .bind(leaf_of_now)
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert!(leaves.len() >= 2, "{leaves:?}");
    let (first, second) = (&leaves[0], &leaves[1]);
    sql::query(&format!("DROP TABLE perennial.{first}"))
        .execute(&fx.pool)
        .await
        .unwrap();
    sql::query(&format!(
        "CREATE VIEW perennial.{first} AS SELECT 1 AS blocked"
    ))
    .execute(&fx.pool)
    .await
    .unwrap();
    let same_window_other_table = first.replace("perennial_task_runs", "perennial_task_run_ends");
    let later_window = second.clone();
    for leaf in [&same_window_other_table, &later_window] {
        sql::query(&format!("DROP TABLE perennial.{leaf}"))
            .execute(&fx.pool)
            .await
            .unwrap();
    }

    let report: CoveragePassReport =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a leaf failure is contained");

    assert!(
        report.failures.iter().any(|failure| matches!(
            &failure.unit,
            PartitionUnit::Leaf { table_name, .. } if *table_name == "perennial_task_runs"
        )),
        "{:?}",
        report.failures
    );
    for leaf in [&same_window_other_table, &later_window] {
        let made: bool = sql::query_scalar("SELECT to_regclass('perennial.' || $1) IS NOT NULL")
            .bind(leaf.clone())
            .fetch_one(&fx.pool)
            .await
            .unwrap();
        assert!(made, "{leaf} was made after the failed leaf");
    }
}

/// A cancelled worker stop ends the pass before its first step.
#[tokio::test]
async fn a_cancelled_worker_stop_ends_the_pass_before_any_step_runs() {
    let fx = TaskSendFixture::new().await;
    let releaser = releaser_of(&fx);
    let mut memory = ReaperPassMemory::new();
    let stop = CancellationToken::new();
    stop.cancel();

    let report = one_pass(&fx, &releaser, &mut memory, &stop).await;

    assert_eq!(report.end, PassEnd::StoppedByWorker);
    assert!(matches!(report.declared_dead, StepOutcome::NotReached));
    assert!(matches!(
        report.partition_maintenance,
        StepOutcome::NotReached
    ));
    assert!(report.succeeded_steps().is_empty());
    assert!(report.failures().is_empty());
}

/// A closed pool ends the pass at the first step, and is not a failed step:
/// no later statement of that pool can run.
#[tokio::test]
async fn a_closed_pool_ends_the_pass_and_is_not_a_failed_step() {
    let fx = TaskSendFixture::new().await;
    let releaser = releaser_of(&fx);
    let mut memory = ReaperPassMemory::new();
    fx.core.close();

    let report = one_pass(&fx, &releaser, &mut memory, &CancellationToken::new()).await;

    assert_eq!(report.end, PassEnd::PoolClosed);
    assert!(matches!(report.declared_dead, StepOutcome::NotReached));
    assert!(report.succeeded_steps().is_empty());
    assert!(report.failures().is_empty());
}

fn unit_failure(retention_class_id: i16) -> PartitionUnitFailure {
    PartitionUnitFailure {
        unit: PartitionUnit::Range {
            range_id: 1,
            retention_class_id,
        },
        error: ContractBreach::fact_missing("id range 1", "leaf").into(),
    }
}

/// The four partition steps are judged one by one: a sub-step that failed on
/// its own (carrying its typed `HistoryError`), a sub-step with a failed unit,
/// and the sub-steps that succeeded.
#[test]
fn each_partition_step_is_failed_or_succeeded_on_its_own() {
    let report = ReaperPassReport {
        partition_maintenance: StepOutcome::Done(MaintenancePassReport {
            coverage: SubStepOutcome::Done(CoveragePassReport::default()),
            close: SubStepOutcome::Failed(HistoryError::from(ContractBreach::outside_its_set(
                "id range 2",
                "state",
                9,
            ))),
            drop: SubStepOutcome::Done(DropPassReport {
                failures: vec![unit_failure(3)],
                ..DropPassReport::default()
            }),
            analyze: SubStepOutcome::Done(AnalyzePassReport::default()),
        }),
        ..ReaperPassReport::default()
    };

    let (failures, succeeded) = report.step_summaries();
    assert_eq!(
        failures.iter().map(|f| f.step).collect::<Vec<_>>(),
        vec![RecoveryStep::PartitionClose, RecoveryStep::PartitionDrop]
    );
    assert_eq!(
        succeeded,
        vec![
            RecoveryStep::PartitionCoverage,
            RecoveryStep::PartitionAnalyze
        ]
    );
    assert!(
        failures[0].cause.contains("id range 2 has the state 9"),
        "{:?}",
        failures[0]
    );
}

#[tokio::test]
async fn a_deadline_pass_whose_batch_cannot_run_returns_an_error_and_is_recorded_as_a_step_failure()
{
    let fx = TaskSendFixture::new().await;
    let closed_pool =
        perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2);
    closed_pool.close();

    let err = run_deadline_pass(
        &closed_pool,
        StatementLog::Off,
        perennial_core_model::core::config::bounded::PassBatchSize::from_constant(64),
    )
    .await;
    assert!(
        matches!(err, Err(BrokerError::Statement(_))),
        "expected BrokerError::Statement on closed pool, got {err:?}"
    );

    // Rename the attempt queue table so the deadline pass SQL fails inside a reaper pass;
    // the failure is recorded under RecoveryStep::TaskDeadlines and deadline_pass stays None.
    sql::query("ALTER TABLE perennial.perennial_attempt_queue RENAME TO attempt_queue_gone")
        .execute(&fx.pool)
        .await
        .expect("rename attempt queue");
    let releaser = releaser_of(&fx);
    let mut memory = ReaperPassMemory::new();
    let options = ReaperPassOptions {
        run_lease_expiry: false,
        run_deadline_expiry: true,
        run_wake_up_deadline_pass: false,
        run_arrival_pass: false,
        run_workflow_arrival_pass: false,
        run_grow_pass: false,
        run_idle_key_sweep: false,
        run_partition_maintenance: false,
        run_relay: false,
        run_change_waiter_pass: false,
        run_purge: false,
        ..ReaperPassOptions::default()
    };
    let report = run_reaper_pass(
        ReaperPassContext {
            main_pool: &fx.core,
            session_pool: &fx.core,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &CancellationToken::new(),
        },
        &mut memory,
        Instant::now(),
        &options,
    )
    .await;

    assert_eq!(report.end, PassEnd::Completed);
    assert!(matches!(
        report.deadline_pass,
        StepOutcome::Failed(BrokerError::Statement(_))
    ));
    assert!(matches!(report.lease_expired_returned, StepOutcome::Off));
    assert!(matches!(report.purge, StepOutcome::Off));
    assert!(
        failed_steps(&report).contains(&RecoveryStep::TaskDeadlines),
        "{:?}",
        report.failures()
    );
}

/// A purge pass goes on past a range that fails. The step failed then, with the
/// count of its failed units and the first of them; a pass with no failed unit
/// succeeded.
#[test]
fn a_purge_pass_with_a_failed_range_is_a_failed_step() {
    let report = |failures| ReaperPassReport {
        purge: StepOutcome::Done(PurgePassReport {
            failures,
            ..PurgePassReport::default()
        }),
        ..ReaperPassReport::default()
    };
    let failed = report(vec![PartitionUnitFailure {
        unit: PartitionUnit::Range {
            range_id: 4,
            retention_class_id: 2,
        },
        error: ContractBreach::fact_missing("id range 4", "leaf").into(),
    }]);
    assert_eq!(failed_steps(&failed), [RecoveryStep::Purge]);
    assert!(failed.succeeded_steps().is_empty());
    let cause = &failed.failures()[0].cause;
    assert!(
        cause.starts_with("1 of its units failed") && cause.contains("range_id: 4"),
        "{cause}"
    );

    let clean = report(Vec::new());
    assert!(clean.failures().is_empty());
    assert_eq!(clean.succeeded_steps(), [RecoveryStep::Purge]);
}

/// A purge turn runs the purge step only, whatever the time since the last one,
/// and starts nothing after the stop of the worker.
#[tokio::test]
async fn a_purge_turn_runs_the_purge_only_and_starts_nothing_after_the_stop() {
    let fx = TaskSendFixture::new().await;
    let mut memory = PurgeTurnMemory::default();
    let options = PurgeOptions::default();
    let stop = CancellationToken::new();

    for _turn in 0..2 {
        let ran = run_purge_turn(&fx.core, StatementLog::Off, &mut memory, &options, &stop).await;
        assert_eq!(ran.succeeded_steps(), [RecoveryStep::Purge]);
        assert_eq!(ran.end, PassEnd::Completed);
    }
    stop.cancel();
    let stopped = run_purge_turn(&fx.core, StatementLog::Off, &mut memory, &options, &stop).await;
    assert!(matches!(stopped.purge, StepOutcome::NotReached));
    assert_eq!(stopped.end, PassEnd::StoppedByWorker);
}

/// Appends `application_name=<name>` to `url` so triggers can distinguish
/// which pool issued a statement.
fn url_with_application_name(url: &str, name: &str) -> String {
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}application_name={name}")
}

/// Installs triggers logging `TG_TABLE_NAME` and `application_name` for
/// attempt-queue updates (recovery) and partition-range updates (maintenance).
async fn install_pool_routing_triggers(fx: &TaskSendFixture) {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "CREATE TABLE perennial.test_pool_writes (
                 relation_name text NOT NULL,
                 application_name text NOT NULL
             );
             CREATE FUNCTION perennial.test_record_pool_write() RETURNS trigger
             LANGUAGE plpgsql AS $body$
             BEGIN
                 INSERT INTO perennial.test_pool_writes
                 VALUES (TG_TABLE_NAME, current_setting('application_name'));
                 RETURN NULL;
             END
             $body$;
             CREATE TRIGGER test_queue_writes AFTER UPDATE ON perennial.perennial_attempt_queue
                 FOR EACH STATEMENT EXECUTE FUNCTION perennial.test_record_pool_write();
             CREATE TRIGGER test_range_writes AFTER INSERT ON perennial.perennial_partition_ranges
                 FOR EACH STATEMENT EXECUTE FUNCTION perennial.test_record_pool_write();",
        )
        .await
        .expect("install pool routing triggers");
}

/// Seeds one expired claimed attempt and advances the test clock by 2 days so
/// one reaper pass runs both lease expiry and partition coverage.
async fn seed_expired_claim_and_advance_clock(fx: &TaskSendFixture) {
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };

    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let prep = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let task_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 2, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now() - interval '120 seconds', \
             lease_until = perennial.perennial_now() - interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1",
    )
    .bind(task_id)
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .expect("expire claim lease");
    fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
}

/// The reaper runs recovery passes (such as lease expiry) on `main_pool` and
/// partition maintenance DDL on `session_pool`.
#[tokio::test]
async fn the_reaper_recovers_on_the_main_pool_and_maintains_on_the_session_pool() {
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;

    let fx = TaskSendFixture::new().await;
    seed_expired_claim_and_advance_clock(&fx).await;
    install_pool_routing_triggers(&fx).await;

    let main_pool =
        session_core_pool_for_test_url(&url_with_application_name(fx.pool.url(), "reaper_main"), 2);
    let session_pool = session_core_pool_for_test_url(
        &url_with_application_name(fx.pool.url(), "reaper_session"),
        2,
    );
    let releaser = releaser_of(&fx);
    let mut memory = ReaperPassMemory::new();
    let stop = CancellationToken::new();
    let report = run_reaper_pass(
        ReaperPassContext {
            main_pool: &main_pool,
            session_pool: &session_pool,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &stop,
        },
        &mut memory,
        Instant::now(),
        &ReaperPassOptions::default(),
    )
    .await;
    main_pool.close();
    session_pool.close();
    assert_eq!(report.end, PassEnd::Completed, "{:?}", report.failures());

    let writes: Vec<(String, String)> =
        sql::query_as("SELECT relation_name, application_name FROM perennial.test_pool_writes")
            .fetch_all(&fx.pool)
            .await
            .expect("read pool writes");
    let queue_writers: Vec<&str> = writes
        .iter()
        .filter(|(rel, _)| rel == "perennial_attempt_queue")
        .map(|(_, app)| app.as_str())
        .collect();
    let range_writers: Vec<&str> = writes
        .iter()
        .filter(|(rel, _)| rel == "perennial_partition_ranges")
        .map(|(_, app)| app.as_str())
        .collect();
    assert!(
        !queue_writers.is_empty(),
        "recovery must update perennial_attempt_queue"
    );
    assert!(
        queue_writers.iter().all(|app| *app == "reaper_main"),
        "{writes:?}"
    );
    assert!(
        !range_writers.is_empty(),
        "maintenance must insert perennial_partition_ranges"
    );
    assert!(
        range_writers.iter().all(|app| *app == "reaper_session"),
        "{writes:?}"
    );
}

/// A failing close unit (an error on one range's update) is contained with its
/// typed `HistoryError` and does not stop the next eligible range from closing.
#[tokio::test]
async fn a_failing_close_unit_does_not_block_the_other_ranges_of_the_close_pass() {
    use perennial_core_store::history::maintenance::pruning::close_eligible_ranges;

    let fx = TaskSendFixture::new().await;
    fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
    let eligible: Vec<(i32, i16)> = sql::query_as(
        "SELECT DISTINCT ON (retention_class_id) range_id, retention_class_id \
         FROM perennial.perennial_partition_ranges \
         WHERE state = 1 \
         ORDER BY retention_class_id, range_id ASC",
    )
    .fetch_all(&fx.pool)
    .await
    .expect("read eligible ranges");
    assert!(
        eligible.len() >= 2,
        "need at least 2 eligible ranges: {eligible:?}"
    );
    let (fail_id, fail_class) = eligible[0];
    let (ok_id, ok_class) = eligible[1];

    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.test_fail_one_range_close() RETURNS trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF NEW.range_id = {fail_id} THEN
                     RAISE EXCEPTION 'simulated close unit failure' USING ERRCODE = 'P0001';
                 END IF;
                 RETURN NEW;
             END;
             $$;
             CREATE TRIGGER test_fail_one_range_close
             BEFORE UPDATE ON perennial.perennial_partition_ranges
             FOR EACH ROW EXECUTE FUNCTION perennial.test_fail_one_range_close();"
        ))
        .await
        .expect("install close failure trigger");

    let report = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a failing close unit is contained");

    assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
    assert_eq!(
        report.failures[0].unit,
        PartitionUnit::Range {
            range_id: fail_id,
            retention_class_id: fail_class,
        }
    );
    assert!(
        matches!(report.failures[0].error, HistoryError::Statement(_)),
        "expected typed HistoryError::Statement, got {:?}",
        report.failures[0].error
    );
    assert!(
        report.outcomes.contains(&RangeCloseOutcome::Closed {
            range_id: ok_id,
            retention_class_id: ok_class,
        }),
        "healthy range must still close: {:?}",
        report.outcomes
    );
}

/// Seeds one ended task on `fx.forever_class` so both forever leaves
/// (`perennial_task_run_ends_c{class}` and `perennial_task_runs_c{class}`) are at
/// least one heap page and eligible for `ANALYZE`.
async fn seed_two_nonempty_forever_leaves(fx: &TaskSendFixture) -> (String, String) {
    use perennial_core_model::core::lifecycle::AttemptFence;
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::broker::terminalization::{
        end_task_run_batch, EndBatchOptions, EndTaskRunItem,
    };
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };

    let item = TaskSendItem::new("plain_task", fx.forever_class, b"{}".to_vec());
    let prep = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let task_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let gen: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 \
         RETURNING claim_generation",
    )
    .bind(task_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .expect("mark begun");
    end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[EndTaskRunItem::worker_completed(
            AttemptFence {
                task_run_id: task_id,
                worker_id: fx.ids.worker_id,
                claim_generation: gen,
                attempt: 1,
            },
            fx.forever_class,
            Some(b"ok".to_vec()),
        )],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("complete forever task");
    let ends_leaf = format!("perennial_task_run_ends_c{}", fx.forever_class);
    let runs_leaf = format!("perennial_task_runs_c{}", fx.forever_class);
    (ends_leaf, runs_leaf)
}

/// A failing analyze unit (a lock-timed-out `ANALYZE` on one open leaf) is
/// contained with its typed `HistoryError` and does not stop the next open
/// leaf from being analyzed.
#[tokio::test]
async fn a_failing_analyze_unit_does_not_block_the_other_leaves_of_the_analyze_pass() {
    use perennial_core_store::broker::pools::session_core_pool_for_test_url;
    use perennial_core_store::history::maintenance::coverage::analyze_grown_open_leaves;

    let fx = TaskSendFixture::new().await;
    let (blocked_leaf, healthy_leaf) = seed_two_nonempty_forever_leaves(&fx).await;

    let db_name: String = sql::query_scalar("SELECT current_database()")
        .fetch_one(&fx.pool)
        .await
        .expect("db name");
    sql::query(&format!(
        "ALTER DATABASE \"{db_name}\" SET lock_timeout = '150ms'"
    ))
    .execute(&fx.pool)
    .await
    .expect("set short lock_timeout on test db");

    let mut locker = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let lock_tx = locker.transaction().await.expect("lock tx");
    // SHARE UPDATE EXCLUSIVE allows pg_relation_size (AccessShareLock) in the candidate
    // discovery query to succeed, while blocking ANALYZE (ShareUpdateExclusiveLock) on
    // blocked_leaf so it hits lock_timeout (55P03) inside analyze_one_leaf.
    lock_tx
        .batch_execute(&format!(
            "LOCK TABLE perennial.{blocked_leaf} IN SHARE UPDATE EXCLUSIVE MODE"
        ))
        .await
        .expect("lock blocked leaf");

    let analyze_pool = session_core_pool_for_test_url(fx.pool.url(), 2);
    let options = AnalyzeOptions {
        min_heap_pages: 1,
        max_leaves_per_pass: None,
    };
    let report = analyze_grown_open_leaves(&analyze_pool, StatementLog::Off, &options)
        .await
        .expect("a failing analyze unit is contained");

    lock_tx.rollback().await.expect("release lock");
    analyze_pool.close();

    assert!(
        report.failures.iter().any(|failure| {
            failure.unit
                == PartitionUnit::OpenLeaf {
                    leaf_name: blocked_leaf.clone(),
                }
                && matches!(failure.error, HistoryError::Statement(_))
        }),
        "blocked leaf must be recorded with typed HistoryError::Statement: {:?}",
        report.failures
    );
    assert!(
        report.leaves_analyzed.contains(&healthy_leaf),
        "healthy leaf must still be analyzed after blocked leaf failed: {:?}",
        report.leaves_analyzed
    );
}
