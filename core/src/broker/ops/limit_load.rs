//! The limited task runs of the newest task runs, with the times from which
//! the load of a run limit over time follows: when each run became due, was
//! claimed and ended. One statement for every limit. Reads only.
//!
//! A workflow run keeps no time of its place, so it is not in this read.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{CorePool, ParameterType, Row, TypedStatement};

/// The limited runs of the newest `$1` task runs, one probe of the queue and
/// of the ends for each. The facts of the window are on every row, so a window
/// with no limited run gives one row with no limit.
static LIST_LIMITED_RUNS: TypedStatement = TypedStatement::new(
    "limit_load_list_limited_runs",
    "WITH recent AS MATERIALIZED ( \
         SELECT t.id, t.retention_class_id, t.run_limit_id, t.limit_key_digest, t.due_at, \
                t.sent_at \
           FROM horsies.horsies_task_runs t \
          ORDER BY t.id DESC, t.retention_class_id DESC LIMIT $1 \
     ), \
     read_window AS ( \
         SELECT count(*)::int8 AS runs, min(sent_at) AS oldest_sent_at FROM recent \
     ) \
     SELECT w.runs, w.oldest_sent_at, horsies.horsies_now() AS as_of, \
            l.name AS limit_name, l.max_open, \
            round(extract(epoch FROM l.place_reuse_after) * 1000000)::int8 AS reuse_micros, \
            r.limit_key_digest, r.due_at, coalesce(q.claimed_at, e.claimed_at) AS claimed_at, \
            e.ended_at \
       FROM read_window w \
       LEFT JOIN (recent r JOIN horsies.horsies_run_limits l \
                    ON l.run_limit_id = r.run_limit_id) ON true \
       LEFT JOIN LATERAL (SELECT x.claimed_at FROM horsies.horsies_attempt_queue x \
                           WHERE x.task_run_id = r.id LIMIT 1) q ON true \
       LEFT JOIN LATERAL (SELECT x.claimed_at, x.ended_at FROM horsies.horsies_task_run_ends x \
                           WHERE x.task_run_id = r.id \
                             AND x.retention_class_id = r.retention_class_id LIMIT 1) e ON true \
      ORDER BY l.name, r.id",
    &[ParameterType::Int8],
);

/// One limited task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LimitedSpan {
    pub key_digest: Uuid,
    pub due_at: DateTime<Utc>,
    /// The latest claim. `None`: no worker has claimed the run, or it ended
    /// with no claim.
    pub claimed_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
}

/// The limited runs of one limit, the oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LimitSpans {
    pub limit_name: String,
    pub max_open: i32,
    /// How long a place stays taken from its take, at the least.
    pub place_reuse: Duration,
    pub spans: Vec<LimitedSpan>,
}

/// The limited runs of the window, by the name of their limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LimitLoadRead {
    /// The task runs that the window holds, limited or not.
    pub runs: i64,
    /// `None`: the database has no task run.
    pub oldest_sent_at: Option<DateTime<Utc>>,
    pub as_of: DateTime<Utc>,
    pub limits: Vec<LimitSpans>,
}

/// Reads the limited runs of the newest `window_runs` task runs.
///
/// Errors: a failed checkout or statement, or a row that does not decode.
pub(crate) async fn read_limit_load(
    pool: &CorePool,
    log: StatementLog,
    window_runs: u32,
) -> Result<LimitLoadRead, BrokerError> {
    let stmt = &LIST_LIMITED_RUNS;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, stmt, deadline).await?;
    let window = i64::from(window_runs);
    let bound = stmt.bind().value(&window).finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let first = rows.first().ok_or_else(|| shape("the window has no row"))?;
    let mut read = LimitLoadRead {
        runs: column(first, stmt, "runs")?,
        oldest_sent_at: column(first, stmt, "oldest_sent_at")?,
        as_of: column(first, stmt, "as_of")?,
        limits: Vec::new(),
    };
    for row in &rows {
        let name: Option<String> = column(row, stmt, "limit_name")?;
        let Some(name) = name else { continue };
        let span = span_of(row)?;
        match read.limits.last_mut() {
            Some(limit) if limit.limit_name == name => limit.spans.push(span),
            Some(_) | None => read.limits.push(LimitSpans {
                limit_name: name,
                max_open: column(row, stmt, "max_open")?,
                place_reuse: reuse_of(column(row, stmt, "reuse_micros")?)?,
                spans: vec![span],
            }),
        }
    }
    Ok(read)
}

fn shape(reason: &str) -> BrokerError {
    BrokerError::RowDecode(RowDecodeError::Shape {
        statement: LIST_LIMITED_RUNS.name(),
        reason: reason.to_owned(),
    })
}

/// A limit with no reuse time frees a place at the end of its holder.
fn reuse_of(micros: Option<i64>) -> Result<Duration, BrokerError> {
    u64::try_from(micros.unwrap_or(0))
        .map(Duration::from_micros)
        .map_err(|_| shape("the reuse time of a place is negative"))
}

fn span_of(row: &Row) -> Result<LimitedSpan, RowDecodeError> {
    let stmt = &LIST_LIMITED_RUNS;
    Ok(LimitedSpan {
        key_digest: column(row, stmt, "limit_key_digest")?,
        due_at: column(row, stmt, "due_at")?,
        claimed_at: column(row, stmt, "claimed_at")?,
        ended_at: column(row, stmt, "ended_at")?,
    })
}
