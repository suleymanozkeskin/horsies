//! The start of a scheduler with retries: the order of its steps, its rule
//! after a failed attempt, and the end of a wait at a stop request.

use serde_json::{json, Value};

use super::*;
use crate::broker::client_family::ClientFamily;
use crate::broker::release_line::{
    LineStage, ReleaseLine, ReleaseLineRefusal, StoredLine, RELEASE_LINE,
};
use crate::broker::BrokerError;
use crate::broker::PoolProfile;
use crate::core::config::resilience::WorkerResilienceConfig;
use crate::handle::HandleConnection;
use crate::manifest::parse_producer_manifest;
use crate::scheduler_manifest::parse_scheduler_manifest;
use crate::test_support::{LogCapture, TestDatabase};

/// No server listens on port 1: the first statement of a handle on this URL
/// fails at its connect, with an error that can clear.
const UNREACHABLE_URL: &str = "postgresql://horsies@127.0.0.1:1/unreachable";

/// The longest wait of a test for a start that is retried or stopped.
const START_WAIT: Duration = Duration::from_secs(10);

/// The first wait of the backoff of these tests: the floor of a delay.
const FIRST_DELAY_MS: u32 = 100;

/// The longest wait of the backoff of these tests.
const MAX_DELAY_MS: u32 = 500;

/// The producer manifest of a handle on `url` that installs the schema at
/// its first operation.
fn producer_manifest_on(url: &str) -> crate::manifest::ProducerManifest {
    let document = json!({
        "manifest_version": 1,
        "database": {
            "database_url": url,
            "session_database": {"kind": "SAME_AS_DATABASE_URL"},
            "pgbouncer_transaction_mode": false,
            "pool_pre_ping": true,
            "pool_size": 5,
            "max_overflow": 0,
            "pool_timeout_seconds": 30,
            "pool_recycle": {"kind": "AFTER_SECONDS", "seconds": 1800},
            "echo": false,
            "tcp_keepalives": {
                "kind": "ON",
                "idle_seconds": 30,
                "interval_seconds": 10,
                "probes": 3
            },
            "tcp_user_timeout": {"kind": "AFTER", "milliseconds": 30000}
        },
        "schema": "MIGRATE_AND_VALIDATE",
        "send": {"retain_rerun_input_default": false},
        "app_databases": {}
    });
    parse_producer_manifest(&document.to_string()).expect("the producer manifest is complete")
}

/// A handle of the Rust family on `url`. Starts nothing.
fn connection_on(url: &str) -> CoreConnection {
    CoreConnection::new(
        producer_manifest_on(url),
        PoolProfile::Producer,
        ClientFamily::Rust,
    )
}

/// An enabled schedule `name` of a 60 s interval in `timezone`.
fn enabled_schedule(name: &str, timezone: &str) -> Value {
    json!({
        "name": name,
        "activation": {
            "kind": "ENABLED",
            "pattern_json": "{\"kind\":\"interval\",\"every\":\"PT1M\"}",
            "timezone": timezone,
            "catch_up_missed": false,
            "max_catch_up_runs": 1,
            "send": {
                "task_name": name,
                "queue": "default",
                "priority": 100,
                "input_json": "{}",
                "task_options": {"kind": "NO_OPTIONS"},
                "retention_class_key": "forever",
                "retain_rerun_input": false
            }
        }
    })
}

/// A scheduler manifest of `schedules` whose backoff waits from
/// [`FIRST_DELAY_MS`] to [`MAX_DELAY_MS`], with the attempt limit
/// `attempts`.
fn manifest_of(schedules: &Value, attempts: &Value) -> SchedulerManifest {
    let document = json!({
        "manifest_version": 1,
        "enabled": true,
        "check_interval_seconds": 1,
        "resilience": {
            "database_retry_initial_ms": FIRST_DELAY_MS,
            "database_retry_max_ms": MAX_DELAY_MS,
            "database_retry_max_attempts": attempts,
            "notify_poll_interval_ms": 5_000
        },
        "schedules": schedules
    });
    parse_scheduler_manifest(&document.to_string())
        .unwrap_or_else(|refused| panic!("the test manifest is complete: {refused}"))
}

fn no_limit() -> Value {
    json!({"kind": "NO_LIMIT"})
}

/// The retry lines of the start that `capture` holds.
fn retry_lines(capture: &LogCapture) -> usize {
    capture
        .lines_starting(tracing::Level::ERROR, "Scheduler start failed")
        .len()
}

/// A backoff of the default config with the attempt limit `attempts` (0:
/// no limit).
fn backoff_of(attempts: u64) -> RetryBackoff {
    RetryBackoff::from_config(&WorkerResilienceConfig {
        database_retry_max_attempts: attempts,
        ..WorkerResilienceConfig::default()
    })
}

/// A refused schedule ends the start at once: the start checks of the
/// manifest run before the connect, so the handle never connects.
#[tokio::test]
async fn a_refused_schedule_ends_the_start_before_any_connect() {
    let connection = connection_on(UNREACHABLE_URL);
    let manifest = manifest_of(
        &json!([enabled_schedule("unknown_zone", "Not/A_Zone")]),
        &no_limit(),
    );

    let ended = tokio::time::timeout(
        START_WAIT,
        SchedulerService::start_with_retries(&connection, manifest, &SchedulerStop::new()),
    )
    .await
    .expect("a refusal ends the start at once");

    assert!(matches!(
        ended,
        Err(SchedulerStartError::UnknownTimezone { ref schedule, .. }) if schedule == "unknown_zone"
    ));
    assert!(matches!(
        connection.connection(),
        HandleConnection::NeverConnected
    ));
}

/// A manifest with no schedule has nothing to fire: the start is idle and
/// connects to nothing.
#[tokio::test]
async fn a_manifest_with_nothing_to_fire_starts_idle_with_no_connect() {
    let connection = connection_on(UNREACHABLE_URL);

    let ended = SchedulerService::start_with_retries(
        &connection,
        manifest_of(&json!([]), &no_limit()),
        &SchedulerStop::new(),
    )
    .await;

    assert!(matches!(
        ended,
        Ok(SchedulerStartEnd::Started(SchedulerStarted::Idle))
    ));
    assert!(matches!(
        connection.connection(),
        HandleConnection::NeverConnected
    ));
}

/// A stop asked for before the start ends it before the connect.
#[tokio::test]
async fn a_stop_before_the_start_ends_it_with_no_connect() {
    let connection = connection_on(UNREACHABLE_URL);
    let stop = SchedulerStop::new();
    stop.request_stop();

    let ended = SchedulerService::start_with_retries(
        &connection,
        manifest_of(&json!([enabled_schedule("stopped", "UTC")]), &no_limit()),
        &stop,
    )
    .await;

    assert!(matches!(ended, Ok(SchedulerStartEnd::StopRequested)));
    assert!(matches!(
        connection.connection(),
        HandleConnection::NeverConnected
    ));
}

/// A database that cannot be reached at the start fails each attempt with
/// an error that can clear: the start tries again after the backoff, with
/// no limit by default, and a stop request during a wait ends it.
#[tokio::test]
async fn a_failed_connect_is_retried_and_a_stop_during_the_wait_ends_the_start() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let stop = SchedulerStop::new();
    let manifest = manifest_of(&json!([enabled_schedule("retried", "UTC")]), &no_limit());
    let start_stop = stop.clone();
    let start = tokio::spawn(async move {
        let connection = connection_on(UNREACHABLE_URL);
        SchedulerService::start_with_retries(&connection, manifest, &start_stop).await
    });

    tokio::time::timeout(START_WAIT, async {
        while retry_lines(&capture) < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start is tried again after each failed connect");
    assert!(
        !start.is_finished(),
        "a failed connect does not end the start"
    );
    for line in capture.lines_starting(tracing::Level::ERROR, "Scheduler start failed") {
        let error = line.field("error").expect("the retry line names its error");
        assert!(
            error.starts_with("the connect or the schema install failed"),
            "{error}"
        );
    }
    stop.request_stop();

    let ended = tokio::time::timeout(START_WAIT, start)
        .await
        .expect("the stop request ends the wait")
        .expect("the start joins");
    assert!(matches!(ended, Ok(SchedulerStartEnd::StopRequested)));
}

/// After its attempt budget the start ends with the last error: with one
/// retry, two attempts and one retry line, then the connect error, which
/// can clear.
#[tokio::test]
async fn the_start_ends_with_the_connect_error_after_its_attempt_budget() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let connection = connection_on(UNREACHABLE_URL);
    let manifest = manifest_of(
        &json!([enabled_schedule("budget", "UTC")]),
        &json!({"kind": "ATTEMPTS", "attempts": 1}),
    );

    let ended = tokio::time::timeout(
        START_WAIT,
        SchedulerService::start_with_retries(&connection, manifest, &SchedulerStop::new()),
    )
    .await
    .expect("the start ends after its budget");

    match ended {
        Err(error @ SchedulerStartError::Connect(_)) => assert!(error.is_retryable(), "{error}"),
        Err(other) => panic!("expected the connect error, got {other}"),
        Ok(SchedulerStartEnd::Started(_) | SchedulerStartEnd::StopRequested) => {
            panic!("expected the connect error, the start ended without one")
        }
    }
    assert_eq!(retry_lines(&capture), 1);
}

/// The start on a database that can be reached installs the schema, checks
/// the client family and writes the state row of each enabled schedule.
#[tokio::test]
async fn a_start_on_a_reachable_database_writes_the_state_rows_and_ticks() {
    let database = TestDatabase::create_empty().await;
    let connection = connection_on(database.url());
    let name = format!("start_retries_{}", uuid::Uuid::new_v4().simple());

    let ended = SchedulerService::start_with_retries(
        &connection,
        manifest_of(&json!([enabled_schedule(&name, "UTC")]), &no_limit()),
        &SchedulerStop::new(),
    )
    .await;

    match ended {
        Ok(SchedulerStartEnd::Started(SchedulerStarted::Active(_active))) => {}
        Ok(SchedulerStartEnd::Started(SchedulerStarted::Idle)) => {
            panic!("an enabled schedule starts an active scheduler")
        }
        Ok(SchedulerStartEnd::StopRequested) => panic!("no stop was requested"),
        Err(error) => panic!("the start on a reachable database failed: {error}"),
    }
    let rows: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM horsies_schedule_state WHERE schedule_name = $1",
            &[&name],
        )
        .await
        .expect("read the state rows")
        .get(0);
    assert_eq!(rows, 1);
    let _closed = connection.close().await;
    database.drop().await;
}

/// The rule after a failed attempt: an error that can clear waits for the
/// next delay while the budget lasts; after the budget, and for an error
/// that does not clear, the start ends.
#[test]
fn an_error_that_can_clear_is_retried_while_the_budget_lasts() {
    let can_clear =
        SchedulerStartError::Connect(BrokerError::ConnectionFailed("no route".to_owned()));
    let mut backoff = backoff_of(1);
    assert!(matches!(
        after_failed_attempt(&can_clear, &mut backoff),
        AfterFailedAttempt::RetryAfter(_)
    ));
    assert_eq!(
        after_failed_attempt(&can_clear, &mut backoff),
        AfterFailedAttempt::EndTheStart
    );

    let does_not_clear =
        SchedulerStartError::ClientFamily(BrokerError::ClaimContract("refused".to_owned()));
    assert_eq!(
        after_failed_attempt(&does_not_clear, &mut backoff_of(0)),
        AfterFailedAttempt::EndTheStart
    );
}

/// One rule for every step: a release line that the database does not
/// admit yet can clear (the advance to this build's line settles), so the
/// start waits for it as a producer does; a newer line, and an advance away
/// from this build's line, do not clear and end the start at once.
#[test]
fn a_line_not_yet_admitted_is_retried_and_a_newer_or_superseded_line_ends_the_start() {
    let not_yet = SchedulerStartError::Connect(BrokerError::ReleaseLine(
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::NoSchema,
            own_line: RELEASE_LINE,
        },
    ));
    assert!(not_yet.is_retryable());
    assert!(matches!(
        after_failed_attempt(&not_yet, &mut backoff_of(0)),
        AfterFailedAttempt::RetryAfter(_)
    ));
    let above = ReleaseLine::from_stored(RELEASE_LINE.as_sql() + 1)
        .expect("the line above this build's line is a release line");
    let newer = SchedulerStartError::Connect(BrokerError::ReleaseLine(ReleaseLineRefusal::Newer {
        stored: LineStage::Settled { line: above },
        own_line: RELEASE_LINE,
    }));
    assert!(!newer.is_retryable());
    assert_eq!(
        after_failed_attempt(&newer, &mut backoff_of(0)),
        AfterFailedAttempt::EndTheStart
    );
}

/// A scheduler that starts on a database settled at an older release line
/// waits: each attempt meets the line that is not admitted yet, and the
/// start tries again after the backoff. When the advance to this build's
/// line settles, the next attempt starts the scheduler.
#[tokio::test]
async fn a_start_on_a_line_not_yet_admitted_waits_and_starts_once_the_line_settles() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let pool = crate::test_support::migrated_pool().await;
    let older = RELEASE_LINE.as_sql() - 1;
    assert!(older >= 1, "this build's line is 1; no older line exists");
    crate::test_support::sql::query("UPDATE horsies_release_line SET settled_line = $1")
        .bind(older)
        .execute(&pool)
        .await
        .expect("settle the database at the older line");
    let manifest = manifest_of(&json!([enabled_schedule("waits", "UTC")]), &no_limit());
    let url = pool.url().to_owned();
    let stop = SchedulerStop::new();
    let start_stop = stop.clone();
    let start = tokio::spawn(async move {
        let connection = connection_on(&url);
        let ended = SchedulerService::start_with_retries(&connection, manifest, &start_stop).await;
        let _closed = connection.close().await;
        ended
    });

    tokio::time::timeout(START_WAIT, async {
        while retry_lines(&capture) < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the start is tried again on a line not admitted yet");
    assert!(
        !start.is_finished(),
        "a line not admitted yet does not end the start"
    );
    crate::test_support::sql::query("UPDATE horsies_release_line SET settled_line = $1")
        .bind(RELEASE_LINE.as_sql())
        .execute(&pool)
        .await
        .expect("settle the database at this build's line");

    let ended = tokio::time::timeout(START_WAIT, start)
        .await
        .expect("the start ends once the line settles")
        .expect("the start joins");
    match ended {
        Ok(SchedulerStartEnd::Started(SchedulerStarted::Active(_active))) => {}
        Ok(SchedulerStartEnd::Started(SchedulerStarted::Idle)) => {
            panic!("an enabled schedule starts an active scheduler")
        }
        Ok(SchedulerStartEnd::StopRequested) => panic!("no stop was requested"),
        Err(error) => panic!("the start on a settled line failed: {error}"),
    }
    stop.request_stop();
}

/// A refused schedule never clears; a database error keeps the flag of its
/// cause.
#[test]
fn a_start_error_is_retryable_only_for_a_database_error_that_can_clear() {
    let refusals = [
        SchedulerStartError::UnknownTimezone {
            schedule: "nightly".to_owned(),
            timezone: "Not/A_Zone".to_owned(),
        },
        SchedulerStartError::CommandRefused {
            schedule: "nightly".to_owned(),
            cause: Box::new(BrokerError::ConnectionFailed("no route".to_owned())),
        },
        SchedulerStartError::NoNextSlot {
            schedule: "nightly".to_owned(),
            after: chrono::Utc::now(),
        },
    ];
    for refusal in refusals {
        assert!(!refusal.is_retryable(), "{refusal}");
    }
    let failures: [fn(BrokerError) -> SchedulerStartError; 3] = [
        SchedulerStartError::Connect,
        SchedulerStartError::ClientFamily,
        SchedulerStartError::ScheduleSync,
    ];
    for failure in failures {
        assert!(failure(BrokerError::ConnectionFailed("no route".to_owned())).is_retryable());
        assert!(!failure(BrokerError::ClaimContract("refused".to_owned())).is_retryable());
    }
}
