//! The runs from which the load of each run limit over time follows: the
//! limited runs of the newest task runs with the times at which each became due,
//! was claimed and ended, the other live holders, and the line and the places
//! that cool down of each key now.
//! One statement for every limit. Reads only.
//!
//! The limited workflow runs of the newest workflow runs are in the read too:
//! each holds its place from the time that the place, or the ended run, keeps.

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

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::run_limits::{decode_max_open_detail, stored_place_reuse};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::core::declarations::PlaceReuse;
use perennial_core_model::core::lifecycle::AttemptQueueState;

/// The most rows that the read takes of the live holders, of the keys with a
/// line and of the places that cool down, each. Engine tuning: past it the end of the chart is below the counts
/// of the limit, and the read stays short.
const LIVE_ROWS_MAXIMUM: u32 = 10_000;

/// Six parts from one snapshot, for the limits by name:
///
/// 1. the limited runs of the newest `$1` task runs, with one probe of the
///    queue, of the places and of the ends for each; the newest `$2` are drawn;
/// 2. the live holders of a place that parts 1 and 5 do not hold;
/// 3. the wait line of each key;
/// 4. each place that cools down now, with the time from which its reuse delay
///    counts: it is free one delay after that time;
/// 5. the limited runs of the newest `$1` workflow runs: the open ones, and those
///    whose place was in use inside the drawn time. An ended run keeps the time of
///    its place itself; it has none when it ended in the line;
/// 6. each change of the bound of a limit inside the drawn time.
///
/// The facts of the window are on every row, so a window with no limited run
/// gives one row with no part.
static LIST_LIMITED_RUNS: TypedStatement = TypedStatement::new(
    "limit_load_list_limited_runs",
    "WITH newest AS MATERIALIZED ( \
         SELECT t.id, t.retention_class_id, t.run_limit_id, t.limit_key_digest, t.due_at, \
                t.sent_at \
           FROM perennial.perennial_task_runs t \
          ORDER BY t.id DESC, t.retention_class_id DESC LIMIT $1 \
     ), \
     recent AS MATERIALIZED ( \
         SELECT n.*, row_number() OVER (ORDER BY n.id DESC, n.retention_class_id DESC) <= $2 \
                    AS is_drawn \
           FROM newest n \
     ), \
     read_window AS ( \
         SELECT count(*) FILTER (WHERE is_drawn)::int8 AS runs, \
                min(sent_at) FILTER (WHERE is_drawn) AS oldest_sent_at, \
                min(sent_at) AS read_since \
           FROM recent \
     ), \
     newest_workflows AS MATERIALIZED ( \
         SELECT t.id, t.run_limit_id, t.limit_key_digest, t.due_at, t.ended_at, \
                t.limit_place_taken_at \
           FROM perennial.perennial_workflow_runs t \
          ORDER BY t.id DESC, t.retention_class_id DESC LIMIT $1 \
     ), \
     workflows AS MATERIALIZED ( \
         SELECT n.* \
           FROM newest_workflows n \
           JOIN perennial.perennial_run_limits m ON m.run_limit_id = n.run_limit_id \
          CROSS JOIN read_window w \
          WHERE n.ended_at IS NULL \
             OR greatest(n.ended_at, \
                         CASE m.place_reuse_from WHEN 2 THEN n.ended_at \
                                                 ELSE n.limit_place_taken_at END \
                             + m.place_reuse_after) \
                >= w.oldest_sent_at \
     ), \
     parts AS ( \
         SELECT 1::int2 AS part, r.run_limit_id, r.limit_key_digest AS key_digest, r.id, \
                false AS is_workflow, r.is_drawn, r.due_at, q.state AS live_state, \
                p.taken_from, coalesce(q.claimed_at, e.claimed_at) AS claimed_at, e.ended_at, \
                NULL::int8 AS in_line, NULL::bytea AS change \
           FROM recent r \
           LEFT JOIN LATERAL (SELECT x.state, x.claimed_at FROM perennial.perennial_attempt_queue x \
                               WHERE x.task_run_id = r.id LIMIT 1) q ON true \
           LEFT JOIN LATERAL (SELECT x.taken_from FROM perennial.perennial_run_limit_places x \
                               WHERE q.state IS NOT NULL AND x.holder_id = r.id LIMIT 1) p ON true \
           LEFT JOIN LATERAL (SELECT x.claimed_at, x.ended_at \
                                FROM perennial.perennial_task_run_ends x \
                               WHERE x.task_run_id = r.id \
                                 AND x.retention_class_id = r.retention_class_id LIMIT 1) e ON true \
          WHERE r.run_limit_id IS NOT NULL \
         UNION ALL \
         (SELECT 2::int2, h.run_limit_id, h.key_digest, h.holder_id, h.holder_kind = 2, false, \
                 CASE WHEN h.holder_kind = 1 THEN w.read_since \
                      ELSE least(h.taken_from, perennial.perennial_now()) END, \
                 NULL::int2, h.taken_from, NULL::timestamptz, NULL::timestamptz, NULL::int8, \
                 NULL::bytea \
            FROM perennial.perennial_run_limit_places h CROSS JOIN read_window w \
           WHERE h.holder_id IS NOT NULL \
             AND NOT EXISTS (SELECT 1 FROM recent r WHERE r.id = h.holder_id) \
             AND NOT EXISTS (SELECT 1 FROM workflows r WHERE r.id = h.holder_id) \
           LIMIT $3) \
         UNION ALL \
         (SELECT 3::int2, k.run_limit_id, k.key_digest, NULL::uuid, false, false, \
                 NULL::timestamptz, NULL::int2, NULL::timestamptz, NULL::timestamptz, \
                 NULL::timestamptz, k.waiters::int8, NULL::bytea \
            FROM perennial.perennial_run_limit_keys k WHERE k.waiters > 0 LIMIT $3) \
         UNION ALL \
         (SELECT 4::int2, c.run_limit_id, c.key_digest, NULL::uuid, false, false, \
                 coalesce(c.taken_from, c.reuse_from) - m.place_reuse_after, \
                 NULL::int2, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz, \
                 NULL::int8, NULL::bytea \
            FROM perennial.perennial_run_limits m \
            JOIN perennial.perennial_run_limit_places c ON c.run_limit_id = m.run_limit_id \
           WHERE m.place_reuse_after IS NOT NULL \
             AND coalesce(c.taken_from, c.reuse_from) > perennial.perennial_now() \
           LIMIT $3) \
         UNION ALL \
         SELECT 5::int2, r.run_limit_id, r.limit_key_digest, r.id, true, false, r.due_at, \
                q.state, p.taken_from, r.limit_place_taken_at, r.ended_at, NULL::int8, \
                NULL::bytea \
           FROM workflows r \
           LEFT JOIN LATERAL (SELECT x.state FROM perennial.perennial_wake_up_queue x \
                               WHERE r.ended_at IS NULL AND x.workflow_run_id = r.id LIMIT 1) q \
                  ON true \
           LEFT JOIN LATERAL (SELECT x.taken_from FROM perennial.perennial_run_limit_places x \
                               WHERE r.ended_at IS NULL AND x.holder_id = r.id LIMIT 1) p ON true \
         UNION ALL \
         (SELECT 6::int2, o.subject_number, NULL::uuid, NULL::uuid, false, false, \
                 o.applied_at, NULL::int2, NULL::timestamptz, NULL::timestamptz, \
                 NULL::timestamptz, NULL::int8, o.answer_detail \
            FROM read_window w \
            JOIN perennial.perennial_operator_commands o ON o.applied_at >= w.oldest_sent_at \
           WHERE o.kind = 19 \
           ORDER BY o.applied_at DESC LIMIT $3) \
     ) \
     SELECT w.runs, w.oldest_sent_at, perennial.perennial_now() AS as_of, \
            l.name AS limit_name, l.max_open, \
            round(extract(epoch FROM l.place_reuse_after) * 1000000)::int8 AS reuse_micros, \
            l.place_reuse_from, \
            s.part, s.key_digest, s.is_workflow, s.is_drawn, s.due_at, s.live_state, s.taken_from, \
            s.claimed_at, s.ended_at, s.in_line, s.change \
       FROM read_window w \
       LEFT JOIN (parts s JOIN perennial.perennial_run_limits l \
                    ON l.run_limit_id = s.run_limit_id) ON true \
      ORDER BY l.name, s.part, s.id",
    &[
        ParameterType::Int8,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// Where a run of a limit stands, with the times that its load follows from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SpanStanding {
    /// It waits in the line of its key since its due time.
    InLine,
    /// It holds a place. It may run from `taken_from`; while that time is
    /// ahead, the place still cools down.
    HoldsPlace {
        taken_from: DateTime<Utc>,
    },
    /// Its start time has not come, or the arrival pass has not seen it yet: it
    /// holds nothing of its key.
    NotArrived,
    Ended {
        ended_at: DateTime<Utc>,
    },
}

/// Which run a span is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpanRun {
    /// One of the task runs whose time the chart draws.
    DrawnTask,
    /// A task run that was sent before the drawn time.
    EarlierTask,
    Workflow,
}

/// One run of a limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LimitedSpan {
    pub key_digest: Uuid,
    pub run: SpanRun,
    /// Since when it can wait. A live holder that was sent before the read has the
    /// start of the read here when it is a task run, and the time of its place
    /// when it is a workflow run.
    pub due_at: DateTime<Utc>,
    /// From when it had its place: the latest claim of a task run, or the time
    /// that an ended workflow run keeps. `None`: it had none.
    pub claimed_at: Option<DateTime<Utc>>,
    pub standing: SpanStanding,
}

/// The runs in the line of a key now, task runs and workflow runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyLine {
    pub key_digest: Uuid,
    pub in_line: u32,
}

/// A place that is not free yet, although no run may run in it now: its last
/// holder ended before the reuse time passed. The next holder may have it already.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CoolingPlace {
    pub key_digest: Uuid,
    /// The time from which its reuse delay counts: the take or the end of its last
    /// holder, as the limit declares.
    pub counts_from: DateTime<Utc>,
}

/// One change of the bound of a limit by an operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BoundChange {
    pub changed_at: DateTime<Utc>,
    /// The most open runs of a key until then.
    pub previous_max_open: i32,
}

/// The runs of one limit, the line and the cooling places of its keys, and the
/// changes of its bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LimitSpans {
    pub limit_name: String,
    /// The most open runs of a key now.
    pub max_open: i32,
    /// `None`: a place is free at the end of its holder.
    pub place_reuse: Option<PlaceReuse>,
    pub spans: Vec<LimitedSpan>,
    pub lines: Vec<KeyLine>,
    pub cooling: Vec<CoolingPlace>,
    /// The changes inside the drawn time, in the order of their time.
    pub changes: Vec<BoundChange>,
}

/// The runs of the limits, by the name of their limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LimitLoadRead {
    /// The task runs whose time is drawn, limited or not.
    pub runs: i64,
    /// `None`: the database has no task run.
    pub oldest_sent_at: Option<DateTime<Utc>>,
    pub as_of: DateTime<Utc>,
    pub limits: Vec<LimitSpans>,
}

/// How many task runs the load reads, and how many of them it draws.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LoadWindow {
    /// The newest runs whose time is drawn.
    pub drawn: u32,
    /// The newest runs that are read. The older part of them holds the runs that
    /// were sent before the drawn time and waited or ran into it.
    pub read: u32,
}

/// Reads the runs of every limit for `window`.
///
/// Errors: a failed checkout or statement, or a row that does not decode.
pub(crate) async fn read_limit_load(
    pool: &CorePool,
    log: StatementLog,
    window: LoadWindow,
) -> Result<LimitLoadRead, BrokerError> {
    let stmt = &LIST_LIMITED_RUNS;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, stmt, deadline).await?;
    let (read_runs, drawn_runs) = (i64::from(window.read), i64::from(window.drawn));
    let live_rows = i64::from(LIVE_ROWS_MAXIMUM);
    let bound = stmt
        .bind()
        .value(&read_runs)
        .value(&drawn_runs)
        .value(&live_rows)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let first = rows.first().ok_or_else(|| shape("the window has no row"))?;
    let mut read = LimitLoadRead {
        runs: column(first, stmt, "runs")?,
        oldest_sent_at: column(first, stmt, "oldest_sent_at")?,
        as_of: column(first, stmt, "as_of")?,
        limits: Vec::new(),
    };
    for row in &rows {
        let name: Option<&str> = column(row, stmt, "limit_name")?;
        let Some(name) = name else { continue };
        let limit = limit_of(&mut read.limits, name, row)?;
        let part: i16 = column(row, stmt, "part")?;
        match part {
            1 | 2 | 5 => limit.spans.push(span_of(row)?),
            3 => limit.lines.push(line_of(row)?),
            4 => limit.cooling.push(CoolingPlace {
                key_digest: column(row, stmt, "key_digest")?,
                counts_from: column(row, stmt, "due_at")?,
            }),
            6 => limit.changes.push(change_of(row)?),
            other => return Err(shape(&format!("the part {other} is not known"))),
        }
    }
    for limit in &mut read.limits {
        limit
            .changes
            .sort_unstable_by_key(|change| change.changed_at);
    }
    Ok(read)
}

/// The limit `name` at the end of `limits`: the rows come in the order of the
/// names, so a new name is a new limit. Allocates a `String` only when a new
/// limit starts.
fn limit_of<'a>(
    limits: &'a mut Vec<LimitSpans>,
    name: &str,
    row: &Row,
) -> Result<&'a mut LimitSpans, BrokerError> {
    if needs_new_limit(limits.last().map(|limit| limit.limit_name.as_str()), name) {
        limits.push(LimitSpans {
            limit_name: name.to_owned(),
            max_open: column(row, &LIST_LIMITED_RUNS, "max_open")?,
            place_reuse: stored_place_reuse(
                &LIST_LIMITED_RUNS,
                column(row, &LIST_LIMITED_RUNS, "reuse_micros")?,
                column(row, &LIST_LIMITED_RUNS, "place_reuse_from")?,
            )?,
            spans: Vec::new(),
            lines: Vec::new(),
            cooling: Vec::new(),
            changes: Vec::new(),
        });
    }
    limits.last_mut().ok_or_else(|| shape("no limit was added"))
}

/// Whether `name` starts a new limit group after `last_name`. Pure.
fn needs_new_limit(last_name: Option<&str>, name: &str) -> bool {
    last_name != Some(name)
}

fn shape(reason: &str) -> BrokerError {
    BrokerError::RowDecode(RowDecodeError::Shape {
        statement: LIST_LIMITED_RUNS.name(),
        reason: reason.to_owned(),
    })
}

/// The state code of an entry that waits in the line of its key. The queue of the
/// wake-ups has the same codes as the queue of the attempts.
const IN_LINE: i16 = AttemptQueueState::WaitsForLimitPlace.to_db_code();

fn run_of(row: &Row) -> Result<SpanRun, RowDecodeError> {
    let stmt = &LIST_LIMITED_RUNS;
    let is_workflow: bool = column(row, stmt, "is_workflow")?;
    let is_drawn: bool = column(row, stmt, "is_drawn")?;
    Ok(match (is_workflow, is_drawn) {
        (true, _) => SpanRun::Workflow,
        (false, true) => SpanRun::DrawnTask,
        (false, false) => SpanRun::EarlierTask,
    })
}

fn change_of(row: &Row) -> Result<BoundChange, RowDecodeError> {
    let stmt = &LIST_LIMITED_RUNS;
    let detail: Option<&[u8]> = column(row, stmt, "change")?;
    let (previous_max_open, _) = decode_max_open_detail(stmt.name(), detail)?;
    Ok(BoundChange {
        changed_at: column(row, stmt, "due_at")?,
        previous_max_open,
    })
}

fn span_of(row: &Row) -> Result<LimitedSpan, RowDecodeError> {
    let stmt = &LIST_LIMITED_RUNS;
    let ended_at: Option<DateTime<Utc>> = column(row, stmt, "ended_at")?;
    let taken_from: Option<DateTime<Utc>> = column(row, stmt, "taken_from")?;
    let live_state: Option<i16> = column(row, stmt, "live_state")?;
    let standing = match (ended_at, taken_from, live_state) {
        (Some(ended_at), _, _) => SpanStanding::Ended { ended_at },
        (None, Some(taken_from), _) => SpanStanding::HoldsPlace { taken_from },
        (None, None, Some(IN_LINE)) => SpanStanding::InLine,
        (None, None, Some(_) | None) => SpanStanding::NotArrived,
    };
    Ok(LimitedSpan {
        key_digest: column(row, stmt, "key_digest")?,
        run: run_of(row)?,
        due_at: column(row, stmt, "due_at")?,
        claimed_at: column(row, stmt, "claimed_at")?,
        standing,
    })
}

fn line_of(row: &Row) -> Result<KeyLine, BrokerError> {
    let in_line: i64 = column(row, &LIST_LIMITED_RUNS, "in_line")?;
    Ok(KeyLine {
        key_digest: column(row, &LIST_LIMITED_RUNS, "key_digest")?,
        in_line: u32::try_from(in_line).map_err(|_| shape("the line of a key is no count"))?,
    })
}

#[cfg(test)]
mod tests {
    use super::needs_new_limit;

    #[test]
    fn needs_new_limit_allocates_once_per_group_over_ten_thousand_rows() {
        let names = ["lim.a", "lim.b", "lim.c", "lim.d", "lim.e"];
        let mut owned: Vec<String> = Vec::new();
        for name in names {
            for _ in 0..2_000 {
                if needs_new_limit(owned.last().map(String::as_str), name) {
                    owned.push(name.to_owned());
                }
            }
        }
        assert_eq!(owned.len(), 5);
    }
}
