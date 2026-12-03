//! Worker runs that hold one task in a scripted child.
//!
//! - The child is a bash script ([`child_holding_its_first_run`]): it
//!   boots, reads the run frame, writes its pid file and answers nothing,
//!   so the task stays held in the child. It takes the `run_lease` frames
//!   that renew the run lease of the run and holds on.
//! - Once the pid file is there, the test writes the start of the attempt
//!   as a child does (`horsies_start_attempt`): the row is RUNNING under the
//!   worker's claim, and the runner heartbeats of the worker cover it. A
//!   start before the run frame reaches the child is an order that no child
//!   produces: a child that ends before it takes the run is replaced, and
//!   the run goes to the next child.
//! - Each test runs on a copy of the installed test template.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::Worker;
use crate::broker::PostgresBroker;
use crate::core::config::app::AppConfig;
use crate::core::config::worker_profile::SelectedProfile;
use crate::core::task::Execution;
use crate::test_support::sql::{self, TestPool, TestPoolOptions};
use crate::test_support::TestDatabase;
use crate::worker::children::ChildLaunch;
use crate::worker::claim_pass::RegisteredClasses;
use crate::worker::config::WorkerConfig;
use crate::worker::error::WorkerError;
use crate::worker::executor::protocol::{
    ChildConnection, ChildLogLevel, ChildProgram, DatabaseUrl,
};
use crate::worker::executor::slots::scripted::{child_holding_its_first_run, held_run_lease_log};
use crate::worker::run_end::{run_end_of, RunPhase, WorkerFailCause, WorkerRunEnd};

/// The longest wait for a claim, a beat or a write that a test expects.
const WAIT: Duration = Duration::from_secs(30);

/// How often a test reads the database while it waits.
const POLL: Duration = Duration::from_millis(100);

/// The longest wait for the end of a worker run.
const STOP_BOUND: Duration = Duration::from_secs(60);

/// The runner heartbeat interval of the heartbeat tests: the smallest that
/// the config takes.
const BEAT_INTERVAL_MS: u64 = 1_000;

/// The last lines of the worker log that a failed wait shows.
const FAILURE_LOG_LINES: usize = 200;

/// The stale threshold of the test whose runner beats must land: a
/// fail-closed window of 30 s (the threshold divided by
/// `FAIL_CLOSED_WINDOW_DIVISOR`), so a beat that lands late under load does
/// not stop the worker.
const HELD_TASK_STALE_THRESHOLD_MS: u64 = 60_000;

/// A drain that ends soon after the stop: the pool kills a child that
/// still holds its task.
const SHORT_DRAIN_SECS: u64 = 1;

/// The outage tolerance of the retried write test: its end is held, so a
/// refused send is sent again within the end-write span.
const RETRIED_WRITE_TOLERANCE: Duration = Duration::from_secs(10);

/// A drain longer than [`STOP_BOUND`]: a run that ends within the bound
/// did not wait for it.
const LONG_DRAIN_SECS: u64 = 120;

/// The start of the attempt of a CLAIMED row, as its child writes it:
/// `horsies_start_attempt` under the worker's claim. No row while the task
/// is not CLAIMED.
const START_AS_THE_CHILD_SQL: &str = "\
SELECT s.outcome
FROM horsies_tasks t
CROSS JOIN LATERAL horsies_start_attempt(
    t.id, t.claimed_by_worker_id, t.claimed_at, 4242, 'scripted-host', 'scripted-child'
) AS s
WHERE t.id = $1 AND t.status = 'CLAIMED'";

/// A test database and a pool on it.
async fn database() -> (TestDatabase, TestPool) {
    let database = TestDatabase::create().await;
    let pool = TestPoolOptions::new()
        .max_connections(4)
        .connect(database.url())
        .await
        .expect("connect the test database");
    (database, pool)
}

/// A folder of its own for the pid file of the child.
fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("horsies-{name}-{}", Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).expect("create the test folder");
    dir
}

/// The connect timeout of the URLs of the tests that fail closed, in
/// seconds: one session connect then spends 1 s, so the regain overhead of
/// the worker is 17 s (probe interval, two connects, reconnect wait, lock
/// statement).
const CONNECT_TIMEOUT_SECS: u32 = 1;

/// The stale threshold of the test that fails closed: a fail-closed window of
/// 20 s, which holds the regain overhead of 17 s.
const FAIL_CLOSED_STALE_THRESHOLD_MS: u64 = 40_000;

/// `url` with the connect timeout [`CONNECT_TIMEOUT_SECS`].
fn with_short_connect_timeout(url: &str) -> String {
    let separator = match url.contains('?') {
        true => '&',
        false => '?',
    };
    format!("{url}{separator}connect_timeout={CONNECT_TIMEOUT_SECS}")
}

/// The app config of `url` with runner heartbeats every
/// [`BEAT_INTERVAL_MS`] and the smallest stale threshold that holds the
/// regain overhead of a worker ([`FAIL_CLOSED_STALE_THRESHOLD_MS`]): the
/// worker fails closed after 20 s with no landed beat.
fn config_with_fast_beats(url: &str) -> AppConfig {
    let mut config = AppConfig::from_database_url(
        with_short_connect_timeout(url),
        crate::OutageTolerance::none(),
        crate::test_support::TEST_KEY_HORIZON,
    );
    config.recovery.runner_heartbeat_interval_ms = BEAT_INTERVAL_MS;
    config.recovery.running_stale_threshold_ms = FAIL_CLOSED_STALE_THRESHOLD_MS;
    config
}

/// A worker of `config` with one isolated child that holds its first run
/// and writes its pid to `pid_file`, and a drain of `drain_secs`.
async fn worker_holding_one_task(config: AppConfig, pid_file: &Path, drain_secs: u64) -> Worker {
    let broker = PostgresBroker::connect_worker_with(&config.database, crate::ClientFamily::Rust)
        .await
        .expect("connect the broker of a worker");
    let database_url = DatabaseUrl::new(config.database.database_url.clone());
    Worker::of_child_specs(
        Arc::new(broker),
        crate::test_support::child_specs::no_child_specs(),
        config,
        WorkerConfig::default(),
        SelectedProfile {
            name: "default".to_owned(),
            profile: serde_json::from_value(serde_json::json!({
                "isolated": {"kind": "isolated_children", "count": 1},
                "drain_timeout": {"secs": drain_secs, "nanos": 0}
            }))
            .expect("a valid test profile"),
        },
        ChildLaunch {
            command: child_holding_its_first_run(pid_file),
            preload: crate::worker::children::PreloadProgram::NoPreloadProgram,
            program: ChildProgram::Host,
            log_level: ChildLogLevel::Info,
            database_url,
            connection: ChildConnection::default(),
        },
        RegisteredClasses::new(HashMap::from([(
            HELD_TASK_NAME.to_owned(),
            Execution::Isolated,
        )])),
    )
    .expect("a valid test worker")
}

/// The task name of [`insert_pending_task`], which the worker of
/// [`worker_holding_one_task`] registers as `ISOLATED`. A row of a name that
/// no live worker registers goes back to its queue for the grace of its
/// claiming worker (`no_capable_worker_grace_ms`, migration 1033) and does
/// not reach the child.
const HELD_TASK_NAME: &str = "held_task_test";

/// One PENDING task of [`HELD_TASK_NAME`] on the default queue, with no
/// retries.
async fn insert_pending_task(pool: &TestPool) -> Uuid {
    let task_id = Uuid::new_v4();
    sql::query(
        "INSERT INTO horsies_tasks (
             id, task_name, queue_name, priority, input, task_options, execution,
             retention_class_key, sent_at, created_at,
             command_fingerprint_version, command_fingerprint, idempotency_key_digest,
             status, enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at,
             started_at, finalizing_at, finalizing_by_worker_id,
             worker_pid, worker_hostname, worker_process_name,
             retry_count, max_retries, next_retry_at, good_until, is_workflow_task,
             updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
         ) VALUES (
             $1, $2, 'default', 100, '{}', NULL, 'ISOLATED',
             'forever', NOW(), NOW(),
             1, decode(repeat('00', 32), 'hex'), NULL,
             'PENDING', NOW(), NULL, NULL, NULL,
             NULL, NULL, NULL,
             NULL, NULL, NULL,
             0, 0, NULL, NULL, FALSE,
             NOW(), FALSE, NULL, NULL
         )",
    )
    .bind(task_id)
    .bind(HELD_TASK_NAME)
    .execute(pool)
    .await
    .expect("insert a pending task");
    task_id
}

/// Wait until the child holds the run of `task_id` (its pid file is
/// there), then write the start of the attempt as the child does
/// ([`START_AS_THE_CHILD_SQL`]). Returns the pid of the child.
async fn start_as_the_child(pool: &TestPool, task_id: Uuid, pid_file: &Path) -> i32 {
    tokio::time::timeout(WAIT, async {
        while !pid_file.exists() {
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the worker claims the task and sends the run to the child");
    let started: Option<String> = sql::query_scalar(START_AS_THE_CHILD_SQL)
        .bind(task_id)
        .fetch_optional(pool)
        .await
        .expect("write the start of the attempt");
    assert_eq!(started.as_deref(), Some("STARTED"));
    child_pid(pid_file)
}

/// The `run_lease` frames that the held child takes before the runner
/// beat test reads the row: the child took one renewal and held on to take
/// the next. A child that ends at a renewal never takes a second one, so
/// the test fails at its wait instead of in a race with the end write.
const RENEWALS_HELD_THROUGH: usize = 2;

/// Wait until the child of `pid_file` took `least` `run_lease` frames
/// ([`held_run_lease_log`]). Returns the count it took.
async fn lease_frames_taken(pid_file: &Path, least: usize) -> usize {
    let lease_log = held_run_lease_log(pid_file);
    tokio::time::timeout(WAIT, async {
        loop {
            let taken = match std::fs::read_to_string(&lease_log) {
                Ok(lines) => lines.lines().count(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
                Err(error) => panic!("read the lease log {}: {error}", lease_log.display()),
            };
            if taken >= least {
                break taken;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the child takes the run lease frames of the covered beat passes")
}

/// The pid that the child wrote to `pid_file`.
fn child_pid(pid_file: &Path) -> i32 {
    std::fs::read_to_string(pid_file)
        .expect("the child wrote its pid")
        .trim()
        .parse()
        .expect("the pid file holds a pid")
}

/// The worker runs its runner heartbeats on the dispatches that its
/// children hold. The RUNNING task that the child holds gets a runner beat
/// of the worker, and the child gets the `run_lease` frames of the
/// covered beat passes; the stop ends the run with no error. While the child
/// holds the run, the worker writes no end of it: after the renewals the
/// row is still RUNNING with no history row.
#[tokio::test]
#[serial_test::serial(timing)]
async fn a_task_held_in_a_child_gets_the_runner_beats_of_the_worker() {
    let (database, pool) = database().await;
    let dir = test_dir("held-task-beats");
    let pid_file = dir.join("child.pid");
    let mut config = config_with_fast_beats(database.url());
    config.recovery.running_stale_threshold_ms = HELD_TASK_STALE_THRESHOLD_MS;
    let worker = worker_holding_one_task(config, &pid_file, SHORT_DRAIN_SECS).await;
    let worker_id = worker.worker_id().to_owned();
    let task_id = insert_pending_task(&pool).await;
    let cancel = worker.cancel_token();
    let run = tokio::spawn(async move { worker.run().await });

    let _pid = start_as_the_child(&pool, task_id, &pid_file).await;
    let beats = tokio::time::timeout(WAIT, async {
        loop {
            let beats: i64 = sql::query_scalar(
                "SELECT count(*) FROM horsies_heartbeats
                 WHERE task_id = $1 AND role = 'runner' AND sender_id = $2",
            )
            .bind(task_id)
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("read the runner beats of the worker");
            if beats >= 1 {
                break beats;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("a runner beat of the worker lands for the held task");
    let renewals = lease_frames_taken(&pid_file, RENEWALS_HELD_THROUGH).await;
    let held: (Option<String>, i64) = sql::query_as(
        "SELECT (SELECT status::text FROM horsies_tasks WHERE id = $1),
                (SELECT count(*) FROM horsies_task_history WHERE task_id = $1)",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .expect("read the held row");
    cancel.cancel();
    let ended = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("the worker stops within the bound")
        .expect("the worker task joins");

    assert!(beats >= 1, "{beats}");
    assert!(renewals >= RENEWALS_HELD_THROUGH, "{renewals}");
    assert_eq!(held, (Some("RUNNING".to_owned()), 0));
    assert!(ended.is_ok(), "the worker stopped with an error: {ended:?}");
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}

/// A worker whose line watch reads an advance request of its own release
/// line stops claiming, drains, deletes its liveness row, and its run
/// returns `Superseded` with `AdvanceRequested`: the core does not end the
/// process (the test process runs on), and the client maps the end to exit
/// 82 after its log flush.
#[tokio::test]
#[serial_test::serial(timing)]
async fn an_advance_request_of_the_worker_s_line_ends_its_run_superseded() {
    use crate::worker::run_end::{SupersededReason, WorkerRunCompleted};

    let (database, pool) = database().await;
    let dir = test_dir("superseded-run");
    let pid_file = dir.join("child.pid");
    let config = config_with_fast_beats(database.url());
    let worker = worker_holding_one_task(config, &pid_file, SHORT_DRAIN_SECS).await;
    let worker_id = worker.worker_id().to_owned();
    let run = tokio::spawn(async move { worker.run().await });
    tokio::time::timeout(WAIT, async {
        loop {
            let rows: i64 = sql::query_scalar(
                "SELECT count(*) FROM horsies_worker_liveness WHERE worker_id = $1",
            )
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("read the liveness row of the worker");
            if rows == 1 {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the worker takes its liveness lock");

    let to = crate::test_support::request_advance_past_this_build(&pool).await;
    let ended = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("the superseded worker stops within the bound")
        .expect("the worker task joins");
    let rows: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_worker_liveness WHERE worker_id = $1")
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("read the liveness row of the worker");

    assert!(
        matches!(
            ended,
            Ok(WorkerRunCompleted::Superseded {
                to_line,
                reason: SupersededReason::AdvanceRequested,
            }) if to_line == to
        ),
        "{ended:?}"
    );
    assert_eq!(
        run_end_of(ended, RunPhase::Serving).exit().code(),
        crate::worker::liveness::RELEASE_LINE_SUPERSEDED_EXIT_CODE
    );
    assert_eq!(rows, 0, "the superseded worker ends its liveness row");
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}

/// A worker whose line watch meets its own line as not yet advanced while
/// the advance to that line migrates from the line before it, and whose
/// stored line records a failed migration of that advance, ends its run
/// through `serve` with `ReleaseLineMigrationFailed`: a failed run with the
/// cause `RELEASE_LINE_MIGRATION_FAILED` and exit 1.
#[tokio::test]
#[serial_test::serial(timing)]
async fn a_recorded_failed_advance_to_the_worker_s_line_ends_its_run_with_migration_failed() {
    use crate::broker::release_line::RELEASE_LINE;
    use crate::broker::BrokerError;

    let (database, pool) = database().await;
    let dir = test_dir("migration-failed-run");
    let pid_file = dir.join("child.pid");
    let config = config_with_fast_beats(database.url());
    let worker = worker_holding_one_task(config, &pid_file, SHORT_DRAIN_SECS).await;
    let worker_id = worker.worker_id().to_owned();
    let run = tokio::spawn(async move { worker.run().await });
    tokio::time::timeout(WAIT, async {
        loop {
            let rows: i64 = sql::query_scalar(
                "SELECT count(*) FROM horsies_worker_liveness WHERE worker_id = $1",
            )
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("read the liveness row of the worker");
            if rows == 1 {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the worker takes its liveness lock");

    crate::test_support::migrating_to_this_build_with_the_refused_migration_recorded(&pool).await;
    let ended = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("the worker stops within the bound")
        .expect("the worker task joins");

    match &ended {
        Err(WorkerError::Broker(BrokerError::ReleaseLineMigrationFailed(failed))) => {
            assert_eq!(failed.to, RELEASE_LINE);
            assert_eq!(failed.version, 1024);
        }
        other => panic!("expected the recorded failure, got {other:?}"),
    }
    let end = run_end_of(ended, RunPhase::Serving);
    assert!(
        matches!(
            &end,
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::ReleaseLineMigrationFailed,
                ..
            }
        ),
        "{end:?}"
    );
    assert_eq!(end.exit().code(), 1);
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}

/// A trigger refuses every runner beat of the worker, so no beat lands for
/// the RUNNING task that the child holds. Past the fail-closed window the
/// watchdog kills the child and stops the worker: the run ends with
/// `RunnerHeartbeatLost`, not retryable, a failed run
/// (`RUNNER_HEARTBEAT_LOST`). The drain is longer than the bound of the
/// run, so a run that ends within the bound had its child killed by the
/// watchdog.
#[tokio::test]
async fn runner_beats_that_cannot_land_stop_the_worker_with_runner_heartbeat_lost() {
    let (database, pool) = database().await;
    let refusal =
        "CREATE FUNCTION test_refuse_runner_beat() RETURNS trigger LANGUAGE plpgsql AS $body$
         BEGIN
             RAISE EXCEPTION 'a runner beat refused by the test';
         END
         $body$;
         CREATE TRIGGER test_refuse_runner_beat BEFORE INSERT ON horsies_heartbeats
             FOR EACH ROW WHEN (NEW.role = 'runner')
             EXECUTE FUNCTION test_refuse_runner_beat();";
    sql::raw_sql(refusal)
        .execute(&pool)
        .await
        .expect("install the refusal of the worker's runner beats");
    let dir = test_dir("held-task-fail-closed");
    let pid_file = dir.join("child.pid");
    let worker = worker_holding_one_task(
        config_with_fast_beats(database.url()),
        &pid_file,
        LONG_DRAIN_SECS,
    )
    .await;
    let task_id = insert_pending_task(&pool).await;
    let run = tokio::spawn(async move { worker.run().await });

    let pid = start_as_the_child(&pool, task_id, &pid_file).await;
    let ended = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("the watchdog stops the worker within the bound")
        .expect("the worker task joins");

    let error = ended.expect_err("a worker whose runner beats failed closed ends with an error");
    match &error {
        WorkerError::RunnerHeartbeatLost { cause } => {
            assert!(
                cause.starts_with("no runner heartbeat landed for"),
                "{cause}"
            );
            assert!(cause.contains("; last error: "), "{cause}");
        }
        other => panic!("expected RunnerHeartbeatLost, got {other:?}"),
    }
    assert!(!error.is_retryable(), "{error}");
    assert!(
        matches!(
            run_end_of(Err(error), RunPhase::Serving),
            WorkerRunEnd::Failed {
                cause: WorkerFailCause::RunnerHeartbeatLost,
                ..
            }
        ),
        "the run end is RUNNER_HEARTBEAT_LOST"
    );
    // SAFETY: signal 0 sends nothing; it only checks that the process exists.
    let exists = unsafe { libc::kill(pid, 0) } == 0;
    assert!(
        !exists,
        "the child {pid} still runs after the worker stopped"
    );
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}

/// Python `test_worker_helpers.py::TestHandleFinalizeError::test_retryable_errors_spawn_retry_as_finalizer`:
/// the retries of an outcome write run in the write itself
/// (`OutcomeWriter::settle`), which the stop drains. Only a held end is
/// sent again within its end-write span: the app declares an outage
/// tolerance ([`RETRIED_WRITE_TOLERANCE`]), so the end is held. With no
/// tolerance every end gets one send and no retry. The test kills the
/// child that holds the RUNNING task; the crash write of the attempt
/// (Python's future stage) meets a trigger that holds its first try for one
/// second and refuses it with SQLSTATE 40001 (`serialization_failure`,
/// class 40: may clear). A sequence counts the tries: `nextval` is not
/// rolled back with the refused statement. The test stops the worker during
/// that first try. The run returns only after the retry committed: the log
/// of committed attempt writes, which an AFTER trigger writes in the
/// transaction of the write, holds the task once, and the retry was logged.
#[tokio::test]
async fn the_stop_waits_for_an_outcome_write_that_is_tried_again() {
    let (database, pool) = database().await;
    sql::raw_sql(
        "CREATE SEQUENCE test_attempt_write_tries;
         CREATE FUNCTION test_refuse_first_attempt_write() RETURNS trigger LANGUAGE plpgsql AS $body$
         BEGIN
             IF nextval('test_attempt_write_tries') = 1 THEN
                 PERFORM pg_sleep(1);
                 RAISE EXCEPTION 'a serialization failure for the test'
                     USING ERRCODE = 'serialization_failure';
             END IF;
             RETURN NEW;
         END
         $body$;
         CREATE TRIGGER test_refuse_first_attempt_write BEFORE INSERT ON horsies_task_attempts
             FOR EACH ROW EXECUTE FUNCTION test_refuse_first_attempt_write();
         CREATE TABLE test_committed_attempt_writes (task_id uuid NOT NULL);
         CREATE FUNCTION test_log_committed_attempt_write() RETURNS trigger LANGUAGE plpgsql AS $body$
         BEGIN
             INSERT INTO test_committed_attempt_writes VALUES (NEW.task_id);
             RETURN NULL;
         END
         $body$;
         CREATE TRIGGER test_log_committed_attempt_write AFTER INSERT ON horsies_task_attempts
             FOR EACH ROW EXECUTE FUNCTION test_log_committed_attempt_write();",
    )
    .execute(&pool)
    .await
    .expect("install the refusal of the first attempt write");
    let dir = test_dir("held-task-write-retry");
    let pid_file = dir.join("child.pid");
    let tolerance = crate::OutageTolerance::tolerate(
        RETRIED_WRITE_TOLERANCE,
        crate::ByteSize::from_mebibytes(256),
    )
    .expect("the test tolerance and budget are inside their bounds");
    let worker = worker_holding_one_task(
        AppConfig::from_database_url(
            database.url(),
            tolerance,
            crate::test_support::TEST_KEY_HORIZON,
        ),
        &pid_file,
        SHORT_DRAIN_SECS,
    )
    .await;
    let task_id = insert_pending_task(&pool).await;
    let capture = crate::test_support::LogCapture::new();
    let guard = capture.set_default();
    let cancel = worker.cancel_token();
    let run = tokio::spawn(async move { worker.run().await });

    let pid = start_as_the_child(&pool, task_id, &pid_file).await;
    // SAFETY: SIGKILL to the pid of the test's own child process.
    let killed = unsafe { libc::kill(pid, libc::SIGKILL) };
    assert_eq!(killed, 0, "kill the child {pid}");
    let tries = || {
        let pool = pool.clone();
        async move {
            sql::query_scalar::<i64>(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END
                 FROM test_attempt_write_tries",
            )
            .fetch_one(&pool)
            .await
            .expect("read the tries of the attempt write")
        }
    };
    let first_try = tokio::time::timeout(WAIT, async {
        while tries().await < 1 {
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    match first_try {
        Ok(()) => {}
        Err(_elapsed) => {
            // The log of the worker names the end that the slot read.
            let events = capture.events();
            let worker_lines: Vec<String> = events
                .iter()
                .skip(events.len().saturating_sub(FAILURE_LOG_LINES))
                .map(|event| format!("{} {}: {:?}", event.level, event.message, event.fields))
                .collect();
            panic!(
                "the crash write of the attempt did not start its first try within {WAIT:?} \
                 after the kill of the child {pid}; worker log: {worker_lines:#?}"
            );
        }
    }
    cancel.cancel();
    let ended = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("the worker stops within the bound")
        .expect("the worker task joins");
    drop(guard);

    let committed: i64 =
        sql::query_scalar("SELECT count(*) FROM test_committed_attempt_writes WHERE task_id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read the committed attempt writes");
    let retry_lines: Vec<String> = capture
        .events()
        .into_iter()
        .filter(|event| {
            event.level == tracing::Level::WARN
                && event
                    .message
                    .starts_with("Finalize retry scheduled for task")
                && event.message.contains(&task_id.to_string())
        })
        .map(|event| event.message)
        .collect();
    assert!(ended.is_ok(), "the worker stopped with an error: {ended:?}");
    assert_eq!(tries().await, 2, "the first try and one retry");
    assert_eq!(committed, 1, "the retry committed before the run returned");
    assert_eq!(retry_lines.len(), 1, "{retry_lines:?}");
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}

/// How long the claim statement of the cut-pass test holds its claim of the
/// row before it commits: the test asks the stop in this time.
const SLOW_CLAIM_SECS: u32 = 2;

/// A stop asked while the claim statement of a pass runs cuts the pass after
/// that statement: the row it claimed reaches no child, and the stop returns
/// it to PENDING before the run of the worker ends, with no wait for its
/// run lease. A trigger holds the claim of the row for
/// [`SLOW_CLAIM_SECS`] and counts it in a sequence (`nextval` is not rolled
/// back), so the test asks the stop while the claim runs.
#[tokio::test]
async fn the_stop_returns_the_rows_of_a_claim_pass_that_it_cut() {
    let (database, pool) = database().await;
    sql::raw_sql(&format!(
        "CREATE SEQUENCE test_claims_started;
         CREATE FUNCTION test_slow_claim() RETURNS trigger LANGUAGE plpgsql AS $body$
         BEGIN
             PERFORM nextval('test_claims_started');
             PERFORM pg_sleep({SLOW_CLAIM_SECS});
             RETURN NEW;
         END
         $body$;
         CREATE TRIGGER test_slow_claim BEFORE UPDATE ON horsies_tasks
             FOR EACH ROW WHEN (OLD.status = 'PENDING' AND NEW.status = 'CLAIMED')
             EXECUTE FUNCTION test_slow_claim();"
    ))
    .execute(&pool)
    .await
    .expect("install the slow claim");
    let dir = test_dir("held-task-cut-pass");
    let pid_file = dir.join("child.pid");
    let worker = worker_holding_one_task(
        AppConfig::from_database_url(
            database.url(),
            crate::OutageTolerance::none(),
            crate::test_support::TEST_KEY_HORIZON,
        ),
        &pid_file,
        SHORT_DRAIN_SECS,
    )
    .await;
    let cancel = worker.cancel_token();
    let run = tokio::spawn(async move { worker.run().await });
    let task_id = insert_pending_task(&pool).await;
    let claims_started = || {
        let pool = pool.clone();
        async move {
            sql::query_scalar::<i64>(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM test_claims_started",
            )
            .fetch_one(&pool)
            .await
            .expect("read the started claims")
        }
    };
    tokio::time::timeout(WAIT, async {
        while claims_started().await < 1 {
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the claim of the row starts");

    cancel.cancel();
    let ended = tokio::time::timeout(STOP_BOUND, run)
        .await
        .expect("the worker stops within the bound")
        .expect("the worker task joins");

    assert!(ended.is_ok(), "the worker stopped with an error: {ended:?}");
    let (status, claimed_by): (String, Option<String>) =
        sql::query_as("SELECT status::text, claimed_by_worker_id FROM horsies_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read the row");
    assert_eq!((status.as_str(), claimed_by), ("PENDING", None));
    assert_eq!(claims_started().await, 1, "the row was claimed once");
    assert!(!pid_file.exists(), "no child took the run of the cut pass");
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}

/// The poll interval of the worker of the liveness gate test: the least
/// that the config takes, so a claim that the gate lets through happens
/// within a short wait.
const GATE_POLL_INTERVAL_MS: u64 = 1_000;

/// What the liveness gate test waits past the recorded regain bound of the
/// worker before it enqueues its task: the watchdog then reads the lock as
/// unconfirmed past the bound.
const PAST_BOUND_MARGIN: Duration = Duration::from_secs(2);

/// How long the liveness gate test keeps the enqueued task in front of a
/// worker whose lock is not held: several poll intervals and many watches
/// (every 250 ms) of the liveness watchdog.
const GATE_CLOSED_WAIT: Duration = Duration::from_secs(5);

/// How long the liveness gate test watches the worker after the task
/// reached its child: many watches of the liveness watchdog.
const AFTER_CLAIM_WAIT: Duration = Duration::from_secs(3);

const GATE_PROBE_URL_ENV: &str = "HORSIES_TEST_LIVENESS_GATE_PROBE_URL";
const GATE_PROBE_PID_FILE_ENV: &str = "HORSIES_TEST_LIVENESS_GATE_PROBE_PID_FILE";
const GATE_PROBE_TEST: &str = "worker::worker::held_task_tests::liveness_gate_worker_process";

/// The backend that holds the liveness lock of `$1` in this database.
const LIVENESS_HOLDER_SQL: &str = "\
SELECT l.pid
FROM pg_locks l
WHERE l.locktype = 'advisory'
  AND l.granted
  AND l.objsubid = 1
  AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
  AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_worker_liveness_key($1)";

/// A trigger that refuses every write of a liveness generation: a new
/// session of the worker cannot take its lock again until the test drops it.
const REFUSE_LIVENESS_TAKES_SQL: &str = "\
CREATE FUNCTION test_refuse_liveness_take() RETURNS trigger LANGUAGE plpgsql AS $body$
BEGIN
    RAISE EXCEPTION 'a liveness take refused by the test';
END
$body$;
CREATE TRIGGER test_refuse_liveness_take BEFORE INSERT OR UPDATE ON horsies_worker_liveness
    FOR EACH ROW EXECUTE FUNCTION test_refuse_liveness_take();";

const ACCEPT_LIVENESS_TAKES_SQL: &str = "\
DROP TRIGGER test_refuse_liveness_take ON horsies_worker_liveness;
DROP FUNCTION test_refuse_liveness_take();";

/// The body of the worker process of the liveness gate test: a worker of
/// [`config_with_fast_beats`] with the poll interval
/// [`GATE_POLL_INTERVAL_MS`] and one child that holds its first run. It runs
/// until the test kills it; its liveness watchdog ends the process with
/// `LIVENESS_LOCK_LOST_EXIT_CODE` when it fails closed. Without the probe
/// variables this test returns at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn liveness_gate_worker_process() {
    let Some(url) = std::env::var_os(GATE_PROBE_URL_ENV) else {
        return;
    };
    let url = url.into_string().expect("the probe URL is UTF-8");
    let pid_file = PathBuf::from(
        std::env::var_os(GATE_PROBE_PID_FILE_ENV).expect("the probe names its pid file"),
    );
    let mut config = config_with_fast_beats(&url);
    config.resilience.notify_poll_interval_ms = GATE_POLL_INTERVAL_MS;
    let worker = worker_holding_one_task(config, &pid_file, SHORT_DRAIN_SECS).await;
    let ended = worker.run().await;
    panic!("the worker run ended while the test held it: {ended:?}");
}

/// The worker process of the liveness gate test: killed and reaped when
/// dropped. Its standard error goes to a file that failures show.
struct WorkerProcess {
    child: std::process::Child,
    stderr_file: PathBuf,
}

impl WorkerProcess {
    fn start(url: &str, pid_file: &Path, stderr_file: PathBuf) -> WorkerProcess {
        let stderr = std::fs::File::create(&stderr_file).expect("create the stderr file");
        let child = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                GATE_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(GATE_PROBE_URL_ENV, url)
            .env(GATE_PROBE_PID_FILE_ENV, pid_file)
            .stdout(std::process::Stdio::null())
            .stderr(stderr)
            .spawn()
            .expect("the worker process starts");
        WorkerProcess { child, stderr_file }
    }

    /// Panics with the exit code and the standard error of the process when
    /// it ended; `when` names the step.
    fn assert_running(&mut self, when: &str) {
        match self
            .child
            .try_wait()
            .expect("read the worker process state")
        {
            None => {}
            Some(status) => panic!(
                "the worker process ended {when} with exit code {:?} (79 is a fail-closed exit \
                 of the liveness watchdog); stderr: {}",
                status.code(),
                std::fs::read_to_string(&self.stderr_file).unwrap_or_default(),
            ),
        }
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        // The process may have ended already; then both calls fail.
        let _killed = self.child.kill();
        let _reaped = self.child.wait();
    }
}

/// The worker id and the recorded regain bound of the only worker of the
/// test database, once its first generation committed.
async fn wait_for_liveness_row(pool: &TestPool, worker: &mut WorkerProcess) -> (String, Duration) {
    let until = std::time::Instant::now() + WAIT;
    loop {
        let row: Option<(String, i64)> =
            sql::query_as("SELECT worker_id, regain_bound_ms FROM horsies_worker_liveness")
                .fetch_optional(pool)
                .await
                .expect("read the liveness row");
        if let Some((worker_id, regain_bound_ms)) = row {
            let regain_bound = Duration::from_millis(
                u64::try_from(regain_bound_ms).expect("a recorded bound above zero"),
            );
            return (worker_id, regain_bound);
        }
        worker.assert_running("before its first liveness generation");
        assert!(
            std::time::Instant::now() < until,
            "the worker took no liveness lock within {WAIT:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// The status and the claiming worker of `task_id`.
async fn task_claim(pool: &TestPool, task_id: Uuid) -> (String, Option<String>) {
    sql::query_as("SELECT status::text, claimed_by_worker_id FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the task row")
}

/// An idle worker whose liveness lock is lost past its regain bound runs on
/// (no task is at risk). A task enqueued while its lock is still not held
/// stays PENDING: the claim gate is closed, so the worker claims nothing
/// that its lock does not cover, and the watchdog never fails closed. Once
/// the lock is taken again, the worker claims the task and its child gets
/// the run, and the worker keeps running with the task held.
///
/// The lock is lost by the end of its session; a trigger refuses every
/// write of a new generation, so the worker cannot take the lock again
/// while the claim pool works, until the test drops the trigger.
#[tokio::test]
#[serial_test::serial(timing)]
async fn an_idle_worker_past_its_regain_bound_claims_only_after_it_holds_its_lock_again() {
    let (database, pool) = database().await;
    let dir = test_dir("liveness-gate");
    let pid_file = dir.join("child.pid");
    let mut worker = WorkerProcess::start(database.url(), &pid_file, dir.join("worker.stderr"));
    let (worker_id, regain_bound) = wait_for_liveness_row(&pool, &mut worker).await;
    let first_generation: i64 =
        sql::query_scalar("SELECT generation FROM horsies_worker_liveness WHERE worker_id = $1")
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("read the first generation");

    sql::raw_sql(REFUSE_LIVENESS_TAKES_SQL)
        .execute(&pool)
        .await
        .expect("install the refusal of the liveness takes");
    let holder: i32 = sql::query_scalar(LIVENESS_HOLDER_SQL)
        .bind(&worker_id)
        .fetch_one(&pool)
        .await
        .expect("a backend holds the liveness lock of the worker");
    let ended: bool = sql::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(holder)
        .fetch_one(&pool)
        .await
        .expect("end the session of the liveness lock");
    assert!(ended, "backend {holder} was not ended");
    tokio::time::sleep(regain_bound + PAST_BOUND_MARGIN).await;
    worker.assert_running("while idle past its regain bound");

    let task_id = insert_pending_task(&pool).await;
    tokio::time::sleep(GATE_CLOSED_WAIT).await;
    worker.assert_running("while its lock was not held and a task waited");
    assert_eq!(
        task_claim(&pool, task_id).await,
        ("PENDING".to_owned(), None),
        "the worker claimed a task while its liveness lock was not held",
    );

    sql::raw_sql(ACCEPT_LIVENESS_TAKES_SQL)
        .execute(&pool)
        .await
        .expect("drop the refusal of the liveness takes");
    tokio::time::timeout(WAIT, async {
        while !pid_file.exists() {
            worker.assert_running("after its lock could be taken again");
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .expect("the worker claims the task and sends the run to its child after the regain");
    let generation: i64 =
        sql::query_scalar("SELECT generation FROM horsies_worker_liveness WHERE worker_id = $1")
            .bind(&worker_id)
            .fetch_one(&pool)
            .await
            .expect("read the generation after the regain");
    let (status, claimed_by) = task_claim(&pool, task_id).await;
    tokio::time::sleep(AFTER_CLAIM_WAIT).await;
    worker.assert_running("with the task held after the regain");

    assert!(
        generation > first_generation,
        "{generation} <= {first_generation}"
    );
    assert_eq!(claimed_by.as_deref(), Some(worker_id.as_str()));
    assert!(
        matches!(status.as_str(), "CLAIMED" | "RUNNING"),
        "the task is {status} after it reached the child"
    );
    let child = child_pid(&pid_file);
    drop(worker);
    // SAFETY: SIGKILL to the pid of the test's own grandchild; it ends at
    // the end of its parent too, so the signal may find no process.
    let _killed = unsafe { libc::kill(child, libc::SIGKILL) };
    pool.close().await;
    database.drop().await;
    std::fs::remove_dir_all(&dir).expect("remove the test folder");
}
