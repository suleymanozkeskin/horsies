//! The retries of the worker's database start: the connect of the worker
//! process ([`connect_until_stopped`]) again after a failure that can clear.
//!
//! - The rule is the library's own ([`StartRetrySchedule::WORKER_START`]):
//!   no client sets it. The wait before retry `n` is
//!   `min(longest, first · 2^(n − 1))`, with the first wait
//!   [`START_RETRY_FIRST_WAIT`] and the longest [`START_RETRY_LONGEST_WAIT`],
//!   moved by a jitter of up to [`START_RETRY_JITTER_SHARE`] up or down, and
//!   never below [`START_RETRY_WAIT_FLOOR`].
//! - The retries after the first attempt are at most [`START_RETRY_LIMIT`].
//! - A failure that cannot clear ([`ProcessConnectError::is_retryable`])
//!   ends the start at once with its cause; no retry follows it.
//! - A stop ends the start with no connection, during a wait and during an
//!   attempt. It is not a failure. An attempt can wait for minutes for the
//!   install lock of another worker; a stop closes its pools.
//!
//! Each failed attempt that is retried is logged as a warning with its
//! cause and its wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::worker::reconnect_flush::JitterFraction;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_store::broker::connect::{
    connect_until_stopped, ConnectEnd, ConnectingProcess, ProcessConnectError, ProcessConnection,
};
use perennial_core_store::broker::connect_inputs::ConnectInputs;

#[cfg(test)]
mod tests;

/// The share of a wait by which its jitter moves it, up or down: a wait
/// `w` becomes a wait from `0.75 · w` to `1.25 · w`. It spreads the
/// retries of the workers that one outage stopped.
pub(crate) const START_RETRY_JITTER_SHARE: f64 = 0.25;

/// The shortest wait between two attempts, after the jitter.
pub(crate) const START_RETRY_WAIT_FLOOR: Duration = Duration::from_millis(100);

/// The wait before the first retry, before its jitter.
pub(crate) const START_RETRY_FIRST_WAIT: Duration = Duration::from_millis(500);

/// The longest wait between two attempts, before its jitter: the doubling
/// stops here.
pub(crate) const START_RETRY_LONGEST_WAIT: Duration = Duration::from_secs(30);

/// The most retries after the first attempt. With the waits above, the
/// retries wait 331.5 s in all before their jitter (0.5 + 1 + 2 + 4 + 8 +
/// 16 s, then 10 waits of 30 s). A start that still fails ends with its
/// last cause; the process supervisor decides the next start.
pub(crate) const START_RETRY_LIMIT: NonZeroU32 = match NonZeroU32::new(16) {
    Some(limit) => limit,
    None => panic!("the start retry limit is above 0"),
};

/// The retry rule of the database start: the first wait, the longest
/// wait, and the most retries after the first attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StartRetrySchedule {
    first_wait: Duration,
    longest_wait: Duration,
    retries: NonZeroU32,
}

impl StartRetrySchedule {
    /// The rule of every worker start: [`START_RETRY_FIRST_WAIT`] doubled up
    /// to [`START_RETRY_LONGEST_WAIT`], at most [`START_RETRY_LIMIT`]
    /// retries.
    pub(crate) const WORKER_START: StartRetrySchedule = StartRetrySchedule {
        first_wait: START_RETRY_FIRST_WAIT,
        longest_wait: START_RETRY_LONGEST_WAIT,
        retries: START_RETRY_LIMIT,
    };

    /// A rule of these values, for the tests of the retries.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) const fn of_values(
        first_wait: Duration,
        longest_wait: Duration,
        retries: NonZeroU32,
    ) -> StartRetrySchedule {
        StartRetrySchedule {
            first_wait,
            longest_wait,
            retries,
        }
    }

    /// The wait before the retry `retry` (1 for the first one), with the jitter `fraction`;
    /// `None` when the schedule has no more retry. Pure.
    pub(crate) fn wait_before(
        &self,
        retry: NonZeroU64,
        fraction: JitterFraction,
    ) -> Option<Duration> {
        self.allows(retry)
            .then(|| jittered_wait(doubled_wait(self, retry), fraction))
    }

    /// Whether the rule allows retry number `retry`. Pure.
    fn allows(&self, retry: NonZeroU64) -> bool {
        retry.get() <= u64::from(self.retries.get())
    }
}

/// The wait before retry `retry` (1 for the first retry), before its
/// jitter: `min(longest, first · 2^(retry − 1))`. A doubling past the
/// range of the clock is the longest wait. Pure.
pub(crate) fn doubled_wait(schedule: &StartRetrySchedule, retry: NonZeroU64) -> Duration {
    let doublings = u32::try_from(retry.get() - 1).unwrap_or(u32::MAX);
    let doubled = 2_u32
        .checked_pow(doublings)
        .and_then(|factor| schedule.first_wait.checked_mul(factor));
    match doubled {
        Some(wait) if wait < schedule.longest_wait => wait,
        Some(_) | None => schedule.longest_wait,
    }
}

/// The wait `doubled` with the jitter `fraction`: from
/// `(1 − share) · doubled` at fraction 0 to `(1 + share) · doubled` at
/// fraction 1 ([`START_RETRY_JITTER_SHARE`]), and at least
/// [`START_RETRY_WAIT_FLOOR`]. Pure.
pub(crate) fn jittered_wait(doubled: Duration, fraction: JitterFraction) -> Duration {
    let factor = 1.0 - START_RETRY_JITTER_SHARE + 2.0 * START_RETRY_JITTER_SHARE * fraction.get();
    doubled.mul_f64(factor).max(START_RETRY_WAIT_FLOOR)
}

/// How one attempt of the database start ended, when it did not fail.
pub(crate) enum StartAttempt<Connection> {
    Connected(Connection),
    /// The stop ended the attempt: the pools that it built are closed.
    Stopped,
}

/// How the database start ended, when it did not fail.
pub(crate) enum DatabaseStart<Connection> {
    /// An attempt connected.
    Connected(Connection),
    /// The stop came during an attempt: no connection is open.
    StoppedDuringAttempt,
    /// The stop came during the wait after a failure that can clear: no
    /// connection is open. `last` is the cause of the last attempt.
    StoppedDuringWait { last: ProcessConnectError },
}

/// Why the database start failed. No connection is open; an install that
/// committed before a later step failed stays committed.
#[derive(Debug, thiserror::Error)]
pub enum DatabaseStartFailed {
    /// Attempt `attempt` failed with a cause that a later connect with the
    /// same build and settings cannot pass: the start is not retried.
    #[error("the database start failed at attempt {attempt} and is not retried: {cause}")]
    NotRetryable {
        attempt: NonZeroU64,
        cause: ProcessConnectError,
    },
    /// `attempts` attempts failed with causes that can clear, and the retry
    /// limit allows no more.
    #[error("the database start failed {attempts} times, the retry limit; the last cause: {last}")]
    RetriesUsed {
        attempts: NonZeroU64,
        last: ProcessConnectError,
    },
}

/// Connects the worker process `process` of family `family` with the parsed
/// settings `inputs` ([`connect_until_stopped`]) and tries again by `schedule`
/// after each failure that can clear. A failure that cannot clear ends the
/// start at once. `stop` ends an attempt and a wait between two attempts.
/// Writes only through the connects (the install of the schema, the session
/// check's NOTIFY).
///
/// The worker builder calls it at the worker start, after the memory fit
/// log and before the connection fit log.
///
/// Errors: [`DatabaseStartFailed`]; no connection is open.
pub(crate) async fn start_database(
    inputs: &ConnectInputs,
    family: ClientFamily,
    process: ConnectingProcess,
    schedule: &StartRetrySchedule,
    stop: &CancellationToken,
) -> Result<DatabaseStart<ProcessConnection>, DatabaseStartFailed> {
    run_with_retries(schedule, stop, JitterFraction::random, || async {
        let ended = connect_until_stopped(inputs, family, process, stop).await?;
        Ok(match ended {
            ConnectEnd::Connected(connection) => StartAttempt::Connected(*connection),
            ConnectEnd::Stopped { pools: _ } => StartAttempt::Stopped,
        })
    })
    .await
}

/// The retry loop of [`start_database`] over the attempt `attempt`, with
/// the jitter fractions of `draw`.
///
/// Errors: as [`start_database`].
pub(crate) async fn run_with_retries<Connection, Attempt, Connecting>(
    schedule: &StartRetrySchedule,
    stop: &CancellationToken,
    draw: fn() -> JitterFraction,
    mut attempt: Attempt,
) -> Result<DatabaseStart<Connection>, DatabaseStartFailed>
where
    Attempt: FnMut() -> Connecting,
    Connecting: Future<Output = Result<StartAttempt<Connection>, ProcessConnectError>>,
{
    let mut attempts = NonZeroU64::MIN;
    loop {
        let cause = match attempt().await {
            Ok(StartAttempt::Connected(connection)) => {
                return Ok(DatabaseStart::Connected(connection))
            }
            Ok(StartAttempt::Stopped) => return Ok(DatabaseStart::StoppedDuringAttempt),
            Err(cause) => cause,
        };
        if !cause.is_retryable() {
            return Err(DatabaseStartFailed::NotRetryable {
                attempt: attempts,
                cause,
            });
        }
        let Some(wait) = schedule.wait_before(attempts, draw()) else {
            return Err(DatabaseStartFailed::RetriesUsed {
                attempts,
                last: cause,
            });
        };
        tracing::warn!(
            attempt = attempts.get(),
            wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            "the database start failed ({cause}); it tries again in {wait:?}"
        );
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = stop.cancelled() => {
                return Ok(DatabaseStart::StoppedDuringWait { last: cause });
            }
        }
        attempts = attempts.saturating_add(1);
    }
}
