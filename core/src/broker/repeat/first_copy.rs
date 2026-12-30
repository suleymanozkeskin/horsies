//! What a refused repeat may say about the first copy of its call.
//!
//! A call that writes in one statement commits by itself. Its client can lose the
//! connection while the statement is on its way, so the first copy can start after its
//! repeat was refused, and commit when the fact that refused the repeat has changed.
//!
//! The statement takes the call lock ([`LOCK_NS_CALL`]) on the first run id of the call, and
//! reads the clock after it. It writes nothing when the id is older than
//! [`MAX_CLIENT_CLOCK_SKEW_SECS`]. So a repeat that gets the lock after that moment knows
//! that no copy runs, and that none can start.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{column, one_row, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::history::identity::uuid7::uuid7_birth_at;
use perennial_core_db::db::{ParameterType, PooledConnection, TypedStatement, WorkDeadline};
use perennial_core_model::core::defaults::{LOCK_NS_CALL, MAX_CLIENT_CLOCK_SKEW_SECS};

/// Tries the call lock of `$2` and reads the clock after it. The lock ends with the statement.
static TRY_CALL_LOCK: TypedStatement = TypedStatement::new(
    "repeat_try_call_lock",
    "WITH tried AS MATERIALIZED ( \
         SELECT pg_try_advisory_xact_lock($1::integer, hashtext($2::uuid::text)) AS is_free \
     ) \
     SELECT tried.is_free, perennial.perennial_clock_timestamp() AS db_now FROM tried",
    &[ParameterType::Int4, ParameterType::Uuid],
);

/// What the call lock and the clock of the database say about the first copy of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FirstCopy {
    /// No copy runs, and none can start.
    CannotCommit,
    /// A copy can still commit.
    Unsettled(UnsettledFirstCopy),
}

/// Why the first copy of a call can still commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsettledFirstCopy {
    /// No copy runs now. One that is on its way can start up to `final_from`.
    MayArrive { final_from: DateTime<Utc> },
    /// A copy runs now.
    StillRuns,
}

/// The state of the first copy of the call with the runs `ids`, in the order of the call.
///
/// Read the runs of the call after this, not before: a copy that ended before the lock was
/// tried has committed its runs by then.
///
/// Errors: the statement failed.
pub(crate) async fn first_copy_of_call(
    connection: &mut PooledConnection,
    log: StatementLog,
    ids: &[Uuid],
    deadline: WorkDeadline,
) -> Result<FirstCopy, BrokerError> {
    let Some(first) = ids.first() else {
        return Ok(FirstCopy::CannotCommit);
    };
    let bound = TRY_CALL_LOCK
        .bind()
        .value(&LOCK_NS_CALL)
        .value(first)
        .finish();
    let row = one_row(
        read_on(connection, log, &bound, deadline).await?,
        &TRY_CALL_LOCK,
    )?;
    let is_free: bool = column(&row, &TRY_CALL_LOCK, "is_free")?;
    let db_now: DateTime<Utc> = column(&row, &TRY_CALL_LOCK, "db_now")?;
    Ok(state_of(is_free, db_now, last_start_of(ids)))
}

/// The last moment at which the one statement of a call with the runs `ids` writes: the
/// statement compares the oldest id. `None`: an id holds no time, so the call never takes
/// the one statement. Pure.
fn last_start_of(ids: &[Uuid]) -> Option<DateTime<Utc>> {
    let births: Option<Vec<DateTime<Utc>>> = ids.iter().copied().map(uuid7_birth_at).collect();
    let oldest = births?.into_iter().min()?;
    oldest.checked_add_signed(Duration::seconds(MAX_CLIENT_CLOCK_SKEW_SECS))
}

/// Pure.
fn state_of(is_free: bool, db_now: DateTime<Utc>, last_start: Option<DateTime<Utc>>) -> FirstCopy {
    match (is_free, last_start) {
        (false, _) => FirstCopy::Unsettled(UnsettledFirstCopy::StillRuns),
        (true, Some(last_start)) if db_now <= last_start => {
            FirstCopy::Unsettled(UnsettledFirstCopy::MayArrive {
                final_from: last_start,
            })
        }
        (true, Some(_) | None) => FirstCopy::CannotCommit,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_free_lock_is_final_only_after_the_last_start_of_the_oldest_id() {
        let now = Utc::now();
        let earlier = now - Duration::milliseconds(1);
        let runs = FirstCopy::Unsettled(UnsettledFirstCopy::StillRuns);
        let may_arrive = FirstCopy::Unsettled(UnsettledFirstCopy::MayArrive { final_from: now });
        assert_eq!(state_of(false, now, Some(earlier)), runs);
        assert_eq!(state_of(false, now, None), runs);
        assert_eq!(state_of(true, now, Some(now)), may_arrive);
        assert_eq!(state_of(true, now, Some(earlier)), FirstCopy::CannotCommit);
        assert_eq!(state_of(true, now, None), FirstCopy::CannotCommit);
    }
}
