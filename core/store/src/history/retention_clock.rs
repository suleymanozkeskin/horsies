//! The clock of retention: the time that counts for the age of a record.
//!
//! Retention counts only time that a pass of a worker saw go by. Each purge pass and each drop pass writes the row of
//! `perennial_retention_clock` before it reads a cutoff. When more than [`RETENTION_CLOCK_TRUSTED_SECS`] lie between two
//! passes, the server clock stepped ahead or no worker ran. The database cannot tell the two apart, so the gap is
//! recorded in `perennial_retention_clock_gaps` and does not count: a record can live longer, and never shorter. The
//! function `perennial_retention_cutoff` of the schema computes each cutoff from these rows.
//!
//! `seen_at` is the time of the last pass and follows the clock back too. A record that is written while the clock is
//! back would age by the whole step when the clock goes ahead again, if the pass compared with an earlier, higher time.
//! So a clock that goes back and ahead records a gap for each step ahead.
//!
//! Why no record goes early: of all steps ahead after the end of a record, take the last moment at which the clock showed
//! the cutoff or an earlier time. Every step ahead after it ended above the cutoff, so its gap is subtracted. The time
//! from that moment to now, without the gaps, is the whole period at least, and the record is as old or older.
//!
//! Two cases are outside that reason, because no pass sees them:
//!
//! - A step ahead of at most [`RETENTION_CLOCK_TRUSTED_SECS`] is no gap. A record can go early by its length.
//! - A clock that goes back and ahead again between two passes shows the passes no step. A run that ends in between
//!   has the end time of the clock that was back, or of its begin when that is later. It can go early by the length of
//!   the step, or by its running time when that is shorter.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::core_rows::{column, one_row, query_on, StatementLog};
use crate::history::errors::HistoryError;
use crate::history::partitions::catalog::checkout_maintenance;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::defaults::RETENTION_CLOCK_TRUSTED_SECS;

/// One statement, so the read of the last pass, the comparison and the write are one step under the lock of the row: of two
/// passes at the same moment, the second compares with what the first wrote. A gap is recorded once, and none is lost.
///
/// `$1`: the longest time that counts, in seconds; `$2`: the time that the feed keeps a leaf, in seconds. The gaps before
/// the cutoff of the longest period are deleted; the snapshot of the statement does not have the gap that it records, and
/// the cutoff then goes to `$1` after the last pass at most, which is before that gap. Two gaps that end at the same time of
/// a clock that went back add up in one row.
static COUNT_TIME_OF_RETENTION: TypedStatement = TypedStatement::new(
    "retention_count_time",
    "WITH clock AS ( \
         INSERT INTO perennial.perennial_retention_clock AS c (seen_at, trusted_for, last_gap) \
         VALUES (perennial.perennial_now(), make_interval(secs => $1::double precision), interval '0') \
         ON CONFLICT ((true)) DO UPDATE \
         SET last_gap = make_interval( \
                 secs => extract(epoch FROM perennial.perennial_now() - c.seen_at)::double precision), \
             seen_at = perennial.perennial_now(), \
             trusted_for = excluded.trusted_for \
         RETURNING seen_at, trusted_for, last_gap, \
                   CASE WHEN last_gap > trusted_for THEN last_gap ELSE interval '0' END AS new_gap \
     ), recorded AS ( \
         INSERT INTO perennial.perennial_retention_clock_gaps (ended_at, length) \
         SELECT seen_at, new_gap FROM clock WHERE new_gap > interval '0' \
         ON CONFLICT (ended_at) DO UPDATE SET length = perennial_retention_clock_gaps.length + excluded.length \
     ), settled AS ( \
         DELETE FROM perennial.perennial_retention_clock_gaps \
         WHERE ended_at <= (SELECT perennial.perennial_retention_cutoff(greatest( \
             make_interval(secs => $2::double precision), \
             (SELECT make_interval(hours => 24 * max(period_days)::integer) \
              FROM perennial.perennial_retention_classes WHERE kind = 1), \
             (SELECT max(max_lag) FROM perennial.perennial_feed_readers)))) \
         RETURNING length \
     ) \
     SELECT extract(epoch FROM clock.new_gap)::double precision AS new_gap_secs, \
            CASE WHEN clock.last_gap < -clock.trusted_for \
                 THEN extract(epoch FROM -clock.last_gap) ELSE 0 END::double precision AS back_secs, \
            ((SELECT coalesce(sum(extract(epoch FROM length)), 0) FROM perennial.perennial_retention_clock_gaps) \
             + extract(epoch FROM clock.new_gap) \
             - (SELECT coalesce(sum(extract(epoch FROM length)), 0) FROM settled))::double precision AS not_counted_secs \
     FROM clock",
    &[ParameterType::Float8, ParameterType::Float8],
);

/// The clock of retention after a pass wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionClock {
    /// The length of the gaps that do not count, of those that can still move a cutoff.
    pub not_counted: Duration,
}

/// Writes the clock of retention: how much time passed since the last pass, and a gap when that is more than counts as
/// time. The next cutoffs of the server follow from it. `feed_keep` is the time that the feed keeps a leaf.
///
/// Effects: one statement in its own transaction, and one warning for a new gap or for a step back.
///
/// Errors: the statement failed ([`HistoryError::Statement`]); nothing was written. The caller drops and purges nothing
/// then: the old clock allows less than the new one, and a later pass writes it.
pub async fn count_time_of_retention(
    pool: &CorePool,
    log: StatementLog,
    feed_keep: Duration,
) -> Result<RetentionClock, HistoryError> {
    let trusted_secs = Duration::from_secs(RETENTION_CLOCK_TRUSTED_SECS).as_secs_f64();
    let feed_keep_secs = feed_keep.as_secs_f64();
    let deadline = pool.worker_parent_work_deadline();
    let mut connection =
        checkout_maintenance(pool, COUNT_TIME_OF_RETENTION.name(), deadline).await?;
    let bound = COUNT_TIME_OF_RETENTION
        .bind()
        .value(&trusted_secs)
        .value(&feed_keep_secs)
        .finish();
    let rows = query_on(&mut connection, log, &bound, deadline).await?;
    let row = one_row(rows, &COUNT_TIME_OF_RETENTION)?;
    let seconds = |name| column::<f64>(&row, &COUNT_TIME_OF_RETENTION, name);
    warn_of_a_step(seconds("new_gap_secs")?, seconds("back_secs")?);
    Ok(RetentionClock {
        not_counted: Duration::from_secs_f64(seconds("not_counted_secs")?.max(0.0)),
    })
}

/// One warning for a new gap, and one for a step back. 0 seconds: there is none.
fn warn_of_a_step(new_gap_secs: f64, back_secs: f64) {
    if new_gap_secs > 0.0 {
        tracing::warn!(
            direction = "ahead",
            seconds = new_gap_secs,
            "the clock of the database server is {new_gap_secs:.0} s ahead of the last purge or drop pass: it stepped \
             ahead, or no worker ran. Retention does not count this time, so records live longer by it"
        );
    }
    if back_secs > 0.0 {
        tracing::warn!(
            direction = "back",
            seconds = back_secs,
            "the clock of the database server stepped back: it is {back_secs:.0} s behind the last purge or drop pass. \
             No record goes earlier because of it"
        );
    }
}

#[cfg(test)]
mod tests;
