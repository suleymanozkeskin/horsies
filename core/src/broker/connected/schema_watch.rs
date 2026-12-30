//! The run-time schema check of a client that is connected as an app or as
//! the web.
//!
//! The connect admits the schema chain once. A migration can commit later,
//! with a `min_compatible_version` above the version of this build: then the
//! build must stop using the database. The client re-reads the newest
//! version and the highest `min_compatible_version` of `perennial_migrations`
//! at most once per [`SCHEMA_CHECK_INTERVAL`], on a connection of its own
//! pool: the read is never part of a caller's transaction.
//!
//! Only a definitive read that shows a minimum above the version of this
//! build latches the refusal ([`SchemaStop`]); the latch stays for the life
//! of the client. A read that failed, or that did not decode, latches
//! nothing, and the next call may read again.
//!
//! A read that waited the whole checkout wait of the pool and got no
//! connection ends its call ([`SchemaCheckRefused::NoConnection`]): the first
//! statement of the call would wait the same time again, and the caller set one
//! wait. After any other failed read the call goes on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::broker::core_rows::{column, first_row, StatementLog};
use crate::broker::schema_admission::{SchemaRead, SchemaStop};
use perennial_core_db::db::{
    CheckoutClass, CheckoutFailure, CorePool, NotSentCause, StatementFailure, TypedStatement,
};

/// The shortest time between two reads of the schema chain by one client.
pub(crate) const SCHEMA_CHECK_INTERVAL: Duration = Duration::from_secs(30);

/// The newest version and the highest minimum of the stored chain.
static READ_SCHEMA_MAXIMA: TypedStatement = TypedStatement::new(
    "read_schema_maxima",
    "SELECT max(version) AS newest_version, \
            max(min_compatible_version) AS newest_minimum \
     FROM perennial.perennial_migrations",
    &[],
);

/// Where the watch of one client stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WatchState {
    /// The chain was read (or admitted by the connect) at this instant.
    ReadAt(Instant),
    /// A definitive read showed a minimum above this build: every call is
    /// refused with this stop.
    Latched(SchemaStop),
}

impl WatchState {
    /// Takes back a read that gave nothing: the chain was read last at
    /// `previous`. A latched watch stays latched.
    fn restore(&mut self, previous: Instant) {
        match self {
            WatchState::ReadAt(read_at) => *read_at = previous,
            WatchState::Latched(_) => {}
        }
    }
}

/// What a call finds when it asks whether a read is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadDue {
    /// The chain was read less than [`SCHEMA_CHECK_INTERVAL`] ago.
    NotDue,
    /// A read is due, and this call owns it. `previous` is the instant of
    /// the read before, which a failed read restores.
    Due { previous: Instant },
    /// The refusal is latched.
    Latched(SchemaStop),
}

/// What one read of the schema chain gave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadOutcome {
    /// A definitive read.
    Read(SchemaRead),
    /// The read failed or did not decode: nothing is known.
    NotRead,
    /// No connection of the pool became free within its checkout wait, so the
    /// read was not sent: nothing is known.
    NoConnection { waited: Duration },
}

/// Why a call that asks for the schema check goes no further.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SchemaCheckRefused {
    /// The chain has a minimum above this build. Every later call meets it.
    Stopped(SchemaStop),
    /// The due read waited `waited`, the whole checkout wait of the pool, and
    /// got no connection. A later call reads again.
    NoConnection { waited: Duration },
}

/// The watch of one client: the schema version of this build and the state.
pub(crate) struct SchemaWatch {
    own_version: i64,
    state: Mutex<WatchState>,
}

impl SchemaWatch {
    /// A watch of a build of schema version `own_version` whose connect
    /// admitted the chain at `admitted_at`.
    pub(crate) fn admitted_at(own_version: i64, admitted_at: Instant) -> SchemaWatch {
        SchemaWatch {
            own_version,
            state: Mutex::new(WatchState::ReadAt(admitted_at)),
        }
    }

    /// Whether a read is due at `now`. A due read is taken by this call: the
    /// state moves to `ReadAt(now)`, so the calls that follow within the
    /// interval do not read again. Pure but for the state.
    fn take_read_due(&self, now: Instant) -> ReadDue {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match *state {
            WatchState::Latched(stop) => ReadDue::Latched(stop),
            WatchState::ReadAt(previous) => {
                match now.saturating_duration_since(previous) >= SCHEMA_CHECK_INTERVAL {
                    true => {
                        *state = WatchState::ReadAt(now);
                        ReadDue::Due { previous }
                    }
                    false => ReadDue::NotDue,
                }
            }
        }
    }

    /// Settles a read that this call took, and answers the call: a stop
    /// latches; a read that gave nothing restores the instant of the read
    /// before, so the next call reads again.
    fn settle(&self, previous: Instant, outcome: ReadOutcome) -> Result<(), SchemaCheckRefused> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match outcome {
            ReadOutcome::Read(read) => match SchemaStop::of_read(read, self.own_version) {
                Some(stop) => {
                    *state = WatchState::Latched(stop);
                    Err(SchemaCheckRefused::Stopped(stop))
                }
                None => Ok(()),
            },
            ReadOutcome::NotRead => {
                state.restore(previous);
                Ok(())
            }
            ReadOutcome::NoConnection { waited } => {
                state.restore(previous);
                Err(SchemaCheckRefused::NoConnection { waited })
            }
        }
    }

    /// Moves the last read `by` into the past, as if the client had read the
    /// chain that long ago. A latched watch stays latched.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn aged_by(&self, by: Duration) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let WatchState::ReadAt(read_at) = *state {
            let aged = read_at
                .checked_sub(by)
                .expect("the monotonic clock reaches back far enough for a test");
            *state = WatchState::ReadAt(aged);
        }
    }

    /// Checks the schema chain at `now` on `pool`: no read inside the
    /// interval, one read otherwise.
    ///
    /// Errors: the [`SchemaStop`] of a latched refusal, or of a definitive
    /// read that shows a minimum above this build; or a read that got no
    /// connection within the checkout wait of `pool`. Another failed read is not
    /// an error: the call goes on, and its own statements meet the failure.
    pub(crate) async fn check(
        &self,
        pool: &CorePool,
        log: StatementLog,
        now: Instant,
    ) -> Result<(), SchemaCheckRefused> {
        match self.take_read_due(now) {
            ReadDue::Latched(stop) => Err(SchemaCheckRefused::Stopped(stop)),
            ReadDue::NotDue => Ok(()),
            ReadDue::Due { previous } => {
                let outcome = read_schema_maxima(pool, log).await;
                self.settle(previous, outcome)
            }
        }
    }
}

/// What a read gave that failed with `failure`. Pure.
fn outcome_of_failed_read(failure: &StatementFailure) -> ReadOutcome {
    match failure {
        StatementFailure::NotSent {
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut { waited, .. }),
            ..
        } => ReadOutcome::NoConnection { waited: *waited },
        StatementFailure::NotSent { .. }
        | StatementFailure::StatementRefused { .. }
        | StatementFailure::OutcomeUnknown { .. } => ReadOutcome::NotRead,
    }
}

/// One read of the newest version and the highest minimum, on a connection
/// of `pool`. Writes nothing.
async fn read_schema_maxima(pool: &CorePool, log: StatementLog) -> ReadOutcome {
    let statement = &READ_SCHEMA_MAXIMA;
    log.log(statement);
    let rows = match pool
        .read(
            CheckoutClass::Batch,
            &statement.bind().finish(),
            pool.caller_work_deadline(),
        )
        .await
    {
        Ok(rows) => rows,
        Err(failure) => {
            tracing::warn!(%failure, "the run-time read of the schema chain failed: {failure}");
            return outcome_of_failed_read(&failure);
        }
    };
    let Some(row) = first_row(rows) else {
        tracing::warn!("the run-time read of the schema chain returned no row");
        return ReadOutcome::NotRead;
    };
    let decoded = column(&row, statement, "newest_version").and_then(|newest_version| {
        column(&row, statement, "newest_minimum").map(|newest_minimum| SchemaRead {
            newest_version,
            newest_minimum,
        })
    });
    match decoded {
        Ok(read) => ReadOutcome::Read(read),
        Err(error) => {
            tracing::warn!(%error, "the run-time read of the schema chain did not decode: {error}");
            ReadOutcome::NotRead
        }
    }
}

#[cfg(test)]
mod tests;
