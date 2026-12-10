//! The retries of the worker's database start: the rule of the manifest,
//! the waits (pure), the retry loop over a scripted attempt on paused time,
//! and the start of a worker against a refused connect.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use super::*;
use crate::broker::release_line::LineCheckError;
use crate::core::config::bounded::BoundedU32;
use crate::db::LoopWork;
use crate::worker_manifest::{RetryAttemptCount, RetryInitialMs, RetryMaxMs};

/// The longest a live start of these tests takes: three refused connects
/// and two waits of at most 250 ms.
const LIVE_START_BOUND: Duration = Duration::from_secs(30);

fn bounded<const MIN: u32, const MAX: u32>(value: u32) -> BoundedU32<MIN, MAX> {
    BoundedU32::try_from(value).expect("a test value inside its bounds")
}

fn resilience(attempts: RetryAttemptLimit) -> ResilienceManifest {
    ResilienceManifest {
        database_retry_initial_ms: RetryInitialMs(bounded(500)),
        database_retry_max_ms: RetryMaxMs(bounded(30_000)),
        database_retry_max_attempts: attempts,
        notify_poll_interval_ms: crate::worker_manifest::PollIntervalMs(bounded(5_000)),
    }
}

fn retry(number: u64) -> NonZeroU64 {
    NonZeroU64::new(number).expect("a retry number above 0")
}

fn retries(limit: u32) -> StartRetryLimit {
    StartRetryLimit::Retries(NonZeroU32::new(limit).expect("a retry limit above 0"))
}

/// The cause of one scripted failed attempt.
type Cause = fn() -> ProcessConnectError;

/// A failure that can clear: the install lock was held for the whole wait.
fn can_clear() -> ProcessConnectError {
    ProcessConnectError::LineCheck(LineCheckError::InstallLock {
        waited: Duration::from_secs(60),
    })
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
fn one_second_schedule(limit: StartRetryLimit) -> StartRetrySchedule {
    StartRetrySchedule::of_values(Duration::from_secs(1), Duration::from_secs(3), limit)
}

/// An attempt that fails with the causes of `script` in order, then
/// connects with the number of the attempt that passed. `calls` counts the
/// attempts.
fn scripted_attempt(
    script: Vec<Cause>,
    calls: Arc<AtomicU64>,
) -> impl FnMut() -> std::future::Ready<Result<u64, ProcessConnectError>> {
    move || {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        let index = usize::try_from(call).expect("a test attempt count fits usize");
        std::future::ready(match script.get(index) {
            Some(cause) => Err(cause()),
            None => Ok(call + 1),
        })
    }
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

/// The rule takes the first wait, the longest wait and the retry limit of
/// the manifest; `NO_LIMIT` is no limit.
#[test]
fn the_schedule_of_a_manifest_takes_its_first_wait_longest_wait_and_retry_limit() {
    let limited = resilience(RetryAttemptLimit::Attempts {
        attempts: RetryAttemptCount(bounded(7)),
    });
    assert_eq!(
        StartRetrySchedule::of_manifest(&limited),
        StartRetrySchedule::of_values(
            Duration::from_millis(500),
            Duration::from_secs(30),
            retries(7)
        )
    );
    let unlimited = resilience(RetryAttemptLimit::NoLimit);
    assert_eq!(
        StartRetrySchedule::of_manifest(&unlimited),
        StartRetrySchedule::of_values(
            Duration::from_millis(500),
            Duration::from_secs(30),
            StartRetryLimit::NoLimit
        )
    );
}

/// The wait doubles from the first wait and stops at the longest wait; a
/// retry number far past the range of the clock is the longest wait.
#[test]
fn each_wait_doubles_from_the_first_wait_up_to_the_longest_wait() {
    let schedule = StartRetrySchedule::of_values(
        Duration::from_millis(500),
        Duration::from_secs(30),
        StartRetryLimit::NoLimit,
    );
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
        &one_second_schedule(StartRetryLimit::NoLimit),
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
        &one_second_schedule(StartRetryLimit::NoLimit),
        &stop,
        no_jitter,
        scripted_attempt(vec![can_clear as Cause; 10], Arc::clone(&calls)),
    )
    .await
    .expect("a stop is not a failure");

    match start {
        DatabaseStart::StoppedDuringWait { last } => assert!(last.is_retryable(), "{last}"),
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
    config.pool_timeout_seconds = 2;
    let schedule = StartRetrySchedule::of_values(
        Duration::from_millis(100),
        Duration::from_millis(200),
        retries(2),
    );

    let failed = tokio::time::timeout(
        LIVE_START_BOUND,
        start_database(
            &config,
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

/// A worker whose settings are refused fails at its first attempt and is
/// not retried: nothing a retry changes can pass it.
#[tokio::test]
async fn a_worker_start_with_refused_settings_is_not_retried() {
    let mut config = PostgresConfig::from_database_url(refused_url());
    config.pgbouncer_transaction_mode = true;

    let failed = tokio::time::timeout(
        LIVE_START_BOUND,
        start_database(
            &config,
            ClientFamily::Rust,
            worker_process(),
            &one_second_schedule(StartRetryLimit::NoLimit),
            &CancellationToken::new(),
        ),
    )
    .await
    .expect("the start ends within its bound");

    match failed {
        Err(DatabaseStartFailed::NotRetryable { attempt, cause }) => {
            assert_eq!(attempt.get(), 1);
            assert!(
                matches!(cause, ProcessConnectError::SettingsRefused(_)),
                "{cause}"
            );
        }
        Err(other) => panic!("refused settings are not retried: {other}"),
        Ok(_) => panic!("refused settings connect nothing"),
    }
}
