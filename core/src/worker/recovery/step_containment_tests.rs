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
use crate::broker::core_rows::StatementLog;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::core::history::commands::CoverageOptions;
use crate::core::history::outcomes::{
    ClosePassReport, CoveragePassReport, DropPassReport, PartitionUnit, PartitionUnitFailure,
    SubStepFailure,
};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;

const FAIL_EVERY_PASS_PASSES: usize = 3;

fn releaser_of(fx: &TaskSendFixture) -> TaskEndDeadWorkerReleaser {
    TaskEndDeadWorkerReleaser::new(
        crate::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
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
    report.failures.iter().map(|failure| failure.step).collect()
}

/// A step that fails on every pass (the idle key sweep: the table of the run
/// limit keys is gone) does not stop the steps after it. The partition
/// coverage of the same pass keeps the leaves open: the leaf that a test
/// dropped is created again, on each of the passes.
#[tokio::test]
async fn a_step_that_fails_on_every_pass_does_not_stop_the_steps_after_it() {
    let fx = TaskSendFixture::new().await;
    let releaser = releaser_of(&fx);
    sql::query("ALTER TABLE horsies.horsies_run_limit_keys RENAME TO keys_gone")
        .execute(&fx.pool)
        .await
        .unwrap();
    let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
    let never_stopped = CancellationToken::new();

    for pass in 0..FAIL_EVERY_PASS_PASSES {
        let leaf = format!("horsies_task_runs_c{}", fx.forever_class);
        sql::query(&format!("DROP TABLE horsies.{leaf}"))
            .execute(&fx.pool)
            .await
            .unwrap();
        let report = one_pass(&fx, &releaser, &mut memory, &never_stopped).await;

        assert_eq!(report.end, PassEnd::Completed, "pass {pass}");
        assert!(
            failed_steps(&report).contains(&RecoveryStep::IdleLimitKeys),
            "pass {pass}: {:?}",
            report.failures
        );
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
                report.succeeded.contains(&later),
                "pass {pass}: {later:?} did not run after the failed step: {:?}",
                report.failures
            );
        }
        let coverage = &report
            .partition_maintenance
            .as_ref()
            .expect("the partition steps ran")
            .coverage;
        assert!(coverage.class_partitions_created >= 1, "pass {pass}");
        let exists: bool = sql::query_scalar("SELECT to_regclass('horsies.' || $1) IS NOT NULL")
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
        "ALTER TABLE horsies.horsies_task_runs DETACH PARTITION horsies.horsies_task_runs_c{failing}"
    ))
    .execute(&fx.pool)
    .await
    .unwrap();
    sql::query(&format!(
        "DROP TABLE horsies.horsies_task_run_ends_c{healthy}"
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
                if *retention_class_id == failing && *table_name == "horsies_task_runs"
        )),
        "{:?}",
        report.failures
    );
    let healthy_again: bool = sql::query_scalar(&format!(
        "SELECT to_regclass('horsies.horsies_task_run_ends_c{healthy}') IS NOT NULL"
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
    let parent = format!("horsies_task_runs_c{class}");
    let leaves: Vec<String> = sql::query_scalar::<String>(
        "SELECT c.relname::text FROM pg_inherits i \
         JOIN pg_class c ON c.oid = i.inhrelid \
         JOIN pg_class p ON p.oid = i.inhparent \
         WHERE p.relname = $1 ORDER BY c.relname",
    )
    .bind(parent)
    .fetch_all(&fx.pool)
    .await
    .unwrap();
    assert!(leaves.len() >= 2, "{leaves:?}");
    let (first, second) = (&leaves[0], &leaves[1]);
    sql::query(&format!("DROP TABLE horsies.{first}"))
        .execute(&fx.pool)
        .await
        .unwrap();
    sql::query(&format!(
        "CREATE VIEW horsies.{first} AS SELECT 1 AS blocked"
    ))
    .execute(&fx.pool)
    .await
    .unwrap();
    let same_window_other_table = first.replace("horsies_task_runs", "horsies_task_run_ends");
    let later_window = second.clone();
    for leaf in [&same_window_other_table, &later_window] {
        sql::query(&format!("DROP TABLE horsies.{leaf}"))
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
            PartitionUnit::Leaf { table_name, .. } if *table_name == "horsies_task_runs"
        )),
        "{:?}",
        report.failures
    );
    for leaf in [&same_window_other_table, &later_window] {
        let made: bool = sql::query_scalar("SELECT to_regclass('horsies.' || $1) IS NOT NULL")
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
    let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
    let stop = CancellationToken::new();
    stop.cancel();

    let report = one_pass(&fx, &releaser, &mut memory, &stop).await;

    assert_eq!(report.end, PassEnd::StoppedByWorker);
    assert!(report.succeeded.is_empty(), "{:?}", report.succeeded);
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

/// A closed pool ends the pass at the first step, and is not a failed step:
/// no later statement of that pool can run.
#[tokio::test]
async fn a_closed_pool_ends_the_pass_and_is_not_a_failed_step() {
    let fx = TaskSendFixture::new().await;
    let releaser = releaser_of(&fx);
    let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
    fx.core.close();

    let report = one_pass(&fx, &releaser, &mut memory, &CancellationToken::new()).await;

    assert_eq!(report.end, PassEnd::PoolClosed);
    assert!(report.succeeded.is_empty(), "{:?}", report.succeeded);
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

fn unit_failure(retention_class_id: i16) -> PartitionUnitFailure {
    PartitionUnitFailure {
        unit: PartitionUnit::Range {
            range_id: 1,
            retention_class_id,
        },
        cause: "boom".to_owned(),
    }
}

/// The four partition steps are judged one by one: a sub-step that failed on
/// its own, a sub-step with a failed unit, and the sub-steps that succeeded.
#[test]
fn each_partition_step_is_failed_or_succeeded_on_its_own() {
    let stop = CancellationToken::new();
    let mut run = PassRun {
        stop: &stop,
        report: ReaperPassReport::default(),
    };
    let report = MaintenancePassReport {
        close: ClosePassReport::default(),
        drop: DropPassReport {
            failures: vec![unit_failure(3)],
            ..DropPassReport::default()
        },
        failed_sub_steps: vec![SubStepFailure {
            sub_step: PartitionSubStep::Close,
            cause: "candidates unreadable".to_owned(),
        }],
        ..MaintenancePassReport::default()
    };

    let kept = run.settle_partition(Ok(report));

    assert!(kept.is_some());
    assert_eq!(
        failed_steps(&run.report),
        vec![RecoveryStep::PartitionClose, RecoveryStep::PartitionDrop]
    );
    assert_eq!(
        run.report.succeeded,
        vec![
            RecoveryStep::PartitionCoverage,
            RecoveryStep::PartitionAnalyze
        ]
    );
    assert_eq!(run.report.failures[0].cause, "candidates unreadable");
}

#[tokio::test]
async fn a_deadline_pass_whose_batch_cannot_run_returns_an_error_and_is_recorded_as_a_step_failure()
{
    let fx = TaskSendFixture::new().await;
    let closed_pool = crate::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2);
    closed_pool.close();

    let err = run_deadline_pass(
        &closed_pool,
        StatementLog::Off,
        crate::broker::expiry_and_orphans::PassBatchSize::from_constant(64),
    )
    .await;
    assert!(
        matches!(err, Err(BrokerError::Statement(_))),
        "expected BrokerError::Statement on closed pool, got {err:?}"
    );

    // Rename the attempt queue table so the deadline pass SQL fails inside a reaper pass;
    // the failure is recorded under RecoveryStep::TaskDeadlines and deadline_pass stays None.
    sql::query("ALTER TABLE horsies.horsies_attempt_queue RENAME TO attempt_queue_gone")
        .execute(&fx.pool)
        .await
        .expect("rename attempt queue");
    let releaser = releaser_of(&fx);
    let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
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
    assert!(report.deadline_pass.is_none());
    assert!(
        failed_steps(&report).contains(&RecoveryStep::TaskDeadlines),
        "{:?}",
        report.failures
    );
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
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "CREATE TABLE horsies.test_pool_writes (
                 relation_name text NOT NULL,
                 application_name text NOT NULL
             );
             CREATE FUNCTION horsies.test_record_pool_write() RETURNS trigger
             LANGUAGE plpgsql AS $body$
             BEGIN
                 INSERT INTO horsies.test_pool_writes
                 VALUES (TG_TABLE_NAME, current_setting('application_name'));
                 RETURN NULL;
             END
             $body$;
             CREATE TRIGGER test_queue_writes AFTER UPDATE ON horsies.horsies_attempt_queue
                 FOR EACH STATEMENT EXECUTE FUNCTION horsies.test_record_pool_write();
             CREATE TRIGGER test_range_writes AFTER INSERT ON horsies.horsies_partition_ranges
                 FOR EACH STATEMENT EXECUTE FUNCTION horsies.test_record_pool_write();",
        )
        .await
        .expect("install pool routing triggers");
}

/// Seeds one expired claimed attempt and advances the test clock by 2 days so
/// one reaper pass runs both lease expiry and partition coverage.
async fn seed_expired_claim_and_advance_clock(fx: &TaskSendFixture) {
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};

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
        "UPDATE horsies.horsies_attempt_queue \
         SET state = 2, worker_id = $2, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now() - interval '120 seconds', \
             lease_until = horsies.horsies_now() - interval '60 seconds', claims = 1 \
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
    use crate::broker::pools::session_core_pool_for_test_url;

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
    let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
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
    assert_eq!(report.end, PassEnd::Completed, "{:?}", report.failures);

    let writes: Vec<(String, String)> =
        sql::query_as("SELECT relation_name, application_name FROM horsies.test_pool_writes")
            .fetch_all(&fx.pool)
            .await
            .expect("read pool writes");
    let queue_writers: Vec<&str> = writes
        .iter()
        .filter(|(rel, _)| rel == "horsies_attempt_queue")
        .map(|(_, app)| app.as_str())
        .collect();
    let range_writers: Vec<&str> = writes
        .iter()
        .filter(|(rel, _)| rel == "horsies_partition_ranges")
        .map(|(_, app)| app.as_str())
        .collect();
    assert!(
        !queue_writers.is_empty(),
        "recovery must update horsies_attempt_queue"
    );
    assert!(
        queue_writers.iter().all(|app| *app == "reaper_main"),
        "{writes:?}"
    );
    assert!(
        !range_writers.is_empty(),
        "maintenance must insert horsies_partition_ranges"
    );
    assert!(
        range_writers.iter().all(|app| *app == "reaper_session"),
        "{writes:?}"
    );
}
