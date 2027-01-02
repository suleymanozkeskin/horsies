//! The retries of the worker's database start: the library rule, the
//! waits (pure), the retry loop over a scripted attempt on paused time, and
//! the start of a worker against a refused connect and behind the install lock
//! of another worker.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::*;
use perennial_core_db::db::LoopWork;
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::error::InstallLockFailure;
use perennial_core_store::broker::migrations::{install_lock_key, SchemaInstallError};
use perennial_core_store::broker::PoolProfile;
use perennial_core_store::test_support::TestDatabase;

/// The longest a live start of these tests takes: three refused connects
/// and two waits of at most 250 ms.
const LIVE_START_BOUND: Duration = Duration::from_secs(30);

fn retry(number: u64) -> NonZeroU64 {
    NonZeroU64::new(number).expect("a retry number above 0")
}

fn retries(limit: u32) -> NonZeroU32 {
    NonZeroU32::new(limit).expect("a retry limit above 0")
}

/// More retries than any scripted attempt of these tests fails.
fn many_retries() -> NonZeroU32 {
    retries(1_000)
}

/// The cause of one scripted failed attempt.
type Cause = fn() -> ProcessConnectError;

/// A failure that can clear: the install lock was held for the whole wait.
fn can_clear() -> ProcessConnectError {
    ProcessConnectError::SchemaInstall(SchemaInstallError::Lock(
        InstallLockFailure::WaitBoundReached {
            waited: Duration::from_secs(60),
        },
    ))
}

/// A failure that cannot clear: the installation row was deleted.
fn cannot_clear() -> ProcessConnectError {
    ProcessConnectError::InstallationNotRecorded
}

/// The middle of the jitter: the wait stays the doubled wait.
fn no_jitter() -> JitterFraction {
    JitterFraction::of(0.5)
}

/// A schedule of 1 s, doubling up to 3 s, with `limit`.
fn one_second_schedule(limit: NonZeroU32) -> StartRetrySchedule {
    StartRetrySchedule::of_values(Duration::from_secs(1), Duration::from_secs(3), limit)
}

/// An attempt that fails with the causes of `script` in order, then
/// connects with the number of the attempt that passed. `calls` counts the
/// attempts.
fn scripted_attempt(
    script: Vec<Cause>,
    calls: Arc<AtomicU64>,
) -> impl FnMut() -> std::future::Ready<Result<StartAttempt<u64>, ProcessConnectError>> {
    move || {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        let index = usize::try_from(call).expect("a test attempt count fits usize");
        std::future::ready(match script.get(index) {
            Some(cause) => Err(cause()),
            None => Ok(StartAttempt::Connected(call + 1)),
        })
    }
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

/// The worker start waits half a second first, doubles each wait up to 30
/// seconds, and allows 16 retries: about 5.5 minutes of waits in all before
/// the jitter.
#[test]
fn the_worker_start_rule_waits_half_a_second_doubled_up_to_thirty_seconds_for_sixteen_retries() {
    let rule = StartRetrySchedule::WORKER_START;
    assert_eq!(
        rule,
        StartRetrySchedule::of_values(
            Duration::from_millis(500),
            Duration::from_secs(30),
            retries(16)
        )
    );
    assert!(rule.allows(retry(16)));
    assert!(!rule.allows(retry(17)));
    let all_waits: Duration = (1..=16)
        .map(|number| doubled_wait(&rule, retry(number)))
        .sum();
    assert_eq!(all_waits, Duration::from_millis(331_500));
}

/// The wait doubles from the first wait and stops at the longest wait; a
/// retry number far past the range of the clock is the longest wait.
#[test]
fn each_wait_doubles_from_the_first_wait_up_to_the_longest_wait() {
    let schedule = StartRetrySchedule::WORKER_START;
    let waits: Vec<u64> = (1..=8)
        .map(|number| {
            u64::try_from(doubled_wait(&schedule, retry(number)).as_millis())
                .expect("a test wait fits u64")
        })
        .collect();
    assert_eq!(
        waits,
        [500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]
    );
    for number in [64, 65, 1_000_000, u64::MAX] {
        assert_eq!(
            doubled_wait(&schedule, retry(number)),
            Duration::from_secs(30)
        );
    }
}

/// The jitter moves a wait by a quarter at most, up or down, and a wait
/// never falls below the floor.
#[test]
fn the_jitter_moves_a_wait_by_a_quarter_at_most_and_never_below_the_floor() {
    let wait = Duration::from_secs(4);
    assert_eq!(
        jittered_wait(wait, JitterFraction::of(0.0)),
        Duration::from_secs(3)
    );
    assert_eq!(jittered_wait(wait, JitterFraction::of(0.5)), wait);
    assert_eq!(
        jittered_wait(wait, JitterFraction::of(1.0)),
        Duration::from_secs(5)
    );
    assert_eq!(
        jittered_wait(Duration::from_millis(100), JitterFraction::of(0.0)),
        START_RETRY_WAIT_FLOOR
    );
}

// ---------------------------------------------------------------------------
// The retry loop, on paused time
// ---------------------------------------------------------------------------

/// Two failures that can clear, then a connect: the start returns the
/// connection of the third attempt after waits of 1 s and 2 s.
#[tokio::test(start_paused = true)]
async fn a_start_that_connects_after_failures_that_can_clear_returns_the_connection() {
    let calls = Arc::new(AtomicU64::new(0));
    let started = tokio::time::Instant::now();

    let start = run_with_retries(
        &one_second_schedule(retries(5)),
        &CancellationToken::new(),
        no_jitter,
        scripted_attempt(vec![can_clear as Cause, can_clear], Arc::clone(&calls)),
    )
    .await
    .expect("the start connects");

    match start {
        DatabaseStart::Connected(attempt) => assert_eq!(attempt, 3),
        DatabaseStart::StoppedDuringAttempt => panic!("no stop was asked"),
        DatabaseStart::StoppedDuringWait { last } => panic!("no stop was asked: {last}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(started.elapsed(), Duration::from_secs(3));
}

/// A failure that cannot clear ends the start at once with its cause and
/// the number of its attempt: no wait and no attempt follow it.
#[tokio::test(start_paused = true)]
async fn a_failure_that_cannot_clear_ends_the_start_at_once_with_its_cause() {
    let calls = Arc::new(AtomicU64::new(0));
    let started = tokio::time::Instant::now();

    let failed = run_with_retries(
        &one_second_schedule(many_retries()),
        &CancellationToken::new(),
        no_jitter,
        scripted_attempt(vec![can_clear as Cause, cannot_clear], Arc::clone(&calls)),
    )
    .await;

    match failed {
        Err(DatabaseStartFailed::NotRetryable { attempt, cause }) => {
            assert_eq!(attempt.get(), 2);
            assert!(
                matches!(cause, ProcessConnectError::InstallationNotRecorded),
                "{cause}"
            );
        }
        Err(other) => panic!("the start ends as not retryable: {other}"),
        Ok(_) => panic!("the start ends as not retryable, not with a connection"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}

/// With a limit of two retries, three failures that can clear end the
/// start with the last cause after the waits of 1 s and 2 s.
#[tokio::test(start_paused = true)]
async fn the_start_ends_with_the_last_cause_when_the_retry_limit_is_used() {
    let calls = Arc::new(AtomicU64::new(0));
    let started = tokio::time::Instant::now();

    let failed = run_with_retries(
        &one_second_schedule(retries(2)),
        &CancellationToken::new(),
        no_jitter,
        scripted_attempt(vec![can_clear as Cause; 3], Arc::clone(&calls)),
    )
    .await;

    match failed {
        Err(DatabaseStartFailed::RetriesUsed { attempts, last }) => {
            assert_eq!(attempts.get(), 3);
            assert!(last.is_retryable(), "{last}");
        }
        Err(other) => panic!("the start ends with its retries used: {other}"),
        Ok(_) => panic!("the start ends with its retries used, not with a connection"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(started.elapsed(), Duration::from_secs(3));
}

/// A stop during the wait after a failure that can clear ends the start at
/// once with no connection and the cause of the last attempt: no attempt
/// follows the stop.
#[tokio::test(start_paused = true)]
async fn a_stop_during_a_wait_ends_the_start_with_no_connection_and_the_last_cause() {
    let calls = Arc::new(AtomicU64::new(0));
    let stop = CancellationToken::new();
    let stopper = stop.clone();
    let _stop_after_half_a_second = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        stopper.cancel();
    });
    let started = tokio::time::Instant::now();

    let start = run_with_retries(
        &one_second_schedule(many_retries()),
        &stop,
        no_jitter,
        scripted_attempt(vec![can_clear as Cause; 10], Arc::clone(&calls)),
    )
    .await
    .expect("a stop is not a failure");

    match start {
        DatabaseStart::StoppedDuringWait { last } => assert!(last.is_retryable(), "{last}"),
        DatabaseStart::StoppedDuringAttempt => panic!("the stop comes during the wait"),
        DatabaseStart::Connected(attempt) => panic!("no attempt connects: {attempt}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(started.elapsed(), Duration::from_millis(500));
}

// ---------------------------------------------------------------------------
// The start of a worker process
// ---------------------------------------------------------------------------

/// A URL whose port refuses every connect: a port that the test bound and
/// released.
fn refused_url() -> String {
    let listener =
        std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free port on the loopback");
    let port = listener
        .local_addr()
        .expect("read the bound address")
        .port();
    drop(listener);
    format!("postgresql://postgres@127.0.0.1:{port}/postgres")
}

/// The settings of `config`, parsed for the pools of a worker parent.
fn worker_inputs(config: PostgresConfig) -> ConnectInputs {
    ConnectInputs::parse_config(config, PoolProfile::Worker).expect("the settings parse")
}

fn worker_process() -> ConnectingProcess {
    ConnectingProcess::Worker {
        loops: LoopWork::WorkerParent {
            beat_interval: Duration::from_secs(5),
        },
    }
}

/// A worker whose database refuses every connect tries again by its rule:
/// with two retries it makes three connects and ends with the last cause,
/// which can clear.
#[tokio::test]
async fn a_worker_start_against_a_refused_connect_tries_again_and_ends_with_its_retryable_cause() {
    let mut config = PostgresConfig::from_database_url(refused_url());
    config.pool_timeout = perennial_core_model::manifest::WholeMicroseconds::from_secs(2);
    let schedule = StartRetrySchedule::of_values(
        Duration::from_millis(100),
        Duration::from_millis(200),
        retries(2),
    );

    let failed = tokio::time::timeout(
        LIVE_START_BOUND,
        start_database(
            &worker_inputs(config),
            ClientFamily::Rust,
            worker_process(),
            &schedule,
            &CancellationToken::new(),
        ),
    )
    .await
    .expect("the start ends within its bound");

    match failed {
        Err(DatabaseStartFailed::RetriesUsed { attempts, last }) => {
            assert_eq!(attempts.get(), 3);
            assert!(last.is_retryable(), "a refused connect can clear: {last}");
        }
        Err(other) => panic!("a refused connect is retried: {other}"),
        Ok(_) => panic!("no connect passes on a refused port"),
    }
}

/// The first attempt of a worker waits for the install lock, which another
/// session holds, as an install of a new schema version does for minutes. A
/// stop ends the start at once, with no connection.
#[tokio::test]
async fn a_stop_during_a_connect_that_waits_for_the_install_lock_ends_the_start() {
    let database = TestDatabase::create_empty().await;
    let holder = database.connect().await;
    let _locked = holder
        .query_one("SELECT pg_advisory_lock($1)", &[&install_lock_key()])
        .await
        .expect("hold the install lock");
    let stop = CancellationToken::new();
    let stopper = stop.clone();
    let _stop_after_half_a_second = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        stopper.cancel();
    });

    let start = tokio::time::timeout(
        LIVE_START_BOUND,
        start_database(
            &worker_inputs(PostgresConfig::from_database_url(database.url().to_owned())),
            ClientFamily::Rust,
            worker_process(),
            &StartRetrySchedule::WORKER_START,
            &stop,
        ),
    )
    .await
    .expect("the stop ends the start, long before the bound of the lock wait")
    .expect("a stop is not a failure");

    assert!(matches!(start, DatabaseStart::StoppedDuringAttempt));
    drop(holder);
    database.drop().await;
}

/// A worker whose TLS file cannot be read fails at its first attempt and is
/// not retried: nothing a retry changes can pass it. The parse of the
/// settings reads no file, so only the connect finds the file missing.
#[tokio::test]
async fn a_worker_start_with_an_unreadable_settings_file_is_not_retried() {
    let config = PostgresConfig::from_database_url(format!(
        "{}?sslmode=verify-full&sslrootcert=/perennial-test-no-such-directory/root.crt",
        refused_url()
    ));

    let failed = tokio::time::timeout(
        LIVE_START_BOUND,
        start_database(
            &worker_inputs(config),
            ClientFamily::Rust,
            worker_process(),
            &one_second_schedule(many_retries()),
            &CancellationToken::new(),
        ),
    )
    .await
    .expect("the start ends within its bound");

    match failed {
        Err(DatabaseStartFailed::NotRetryable { attempt, cause }) => {
            assert_eq!(attempt.get(), 1);
            assert!(
                matches!(
                    cause,
                    ProcessConnectError::ConnectionSettingsUnreadable { .. }
                ),
                "{cause}"
            );
        }
        Err(other) => panic!("unreadable settings are not retried: {other}"),
        Ok(_) => panic!("unreadable settings connect nothing"),
    }
}
