//! The run limits by name, each with what its keys do now: one statement for
//! a page of limits. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::RunLimitWhenFull;
use crate::db::{CorePool, ParameterType, Row, TypedStatement};

/// The most keys in use that the counts of one limit read. Engine tuning: a
/// higher value makes the read of a limit with more keys longer; a limit that
/// passes it says that its counts stopped.
pub(crate) const COUNTED_KEYS_MAXIMUM: u32 = 10_000;

/// A key is in use while a run holds or awaits a place, or while a place cools
/// down (`idle_from` is the last time at which a place of an idle key is free
/// again). Only a limit with a reuse time has places that cool down, so the
/// places are read for such a limit only.
static LIST_LIMITS: TypedStatement = TypedStatement::new(
    "limit_list_page",
    "SELECT l.name, l.max_open, l.when_full, l.key_field, \
            round(extract(epoch FROM l.place_reuse_after) * 1000000)::int8 AS reuse_micros, \
            u.keys_in_use, u.full_keys, u.held, u.cooling, u.waiting \
       FROM (SELECT * FROM horsies.horsies_run_limits \
              WHERE name > $1 ORDER BY name LIMIT $2) l \
       CROSS JOIN LATERAL ( \
           SELECT count(*)::int8 AS keys_in_use, \
                  count(*) FILTER (WHERE k.holders + c.free_later >= l.max_open)::int8 \
                      AS full_keys, \
                  coalesce(sum(k.holders - c.held_later), 0)::int8 AS held, \
                  coalesce(sum(c.held_later + c.free_later), 0)::int8 AS cooling, \
                  coalesce(sum(k.waiters), 0)::int8 AS waiting \
             FROM (SELECT x.key_digest, x.holders, x.waiters \
                     FROM horsies.horsies_run_limit_keys x \
                    WHERE x.run_limit_id = l.run_limit_id \
                      AND (x.idle_from IS NULL OR x.idle_from > horsies.horsies_now()) \
                    LIMIT $3) k \
             CROSS JOIN LATERAL ( \
                 SELECT count(*) FILTER (WHERE p.taken_from > horsies.horsies_now()) \
                            AS held_later, \
                        count(*) FILTER (WHERE p.reuse_from > horsies.horsies_now()) \
                            AS free_later \
                   FROM horsies.horsies_run_limit_places p \
                  WHERE l.place_reuse_after IS NOT NULL \
                    AND p.run_limit_id = l.run_limit_id AND p.key_digest = k.key_digest) c) u \
      ORDER BY l.name",
    &[
        ParameterType::Text,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// One run limit, with the counts of its keys in use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListedLimit {
    pub name: String,
    pub max_open: i32,
    pub when_full: RunLimitWhenFull,
    /// The input field that keys the limit. `None`: the limit is keyed by no
    /// field.
    pub key_field: Option<String>,
    /// `None`: a place is free at the end of its holder.
    pub place_reuse: Option<Duration>,
    pub keys_in_use: i64,
    /// The keys whose places are all held or cooling.
    pub full_keys: i64,
    /// The places whose holder may run.
    pub held: i64,
    /// The places that no run may use yet.
    pub cooling: i64,
    pub waiting: i64,
}

impl ListedLimit {
    /// Whether the counts stopped at [`COUNTED_KEYS_MAXIMUM`] keys. Pure.
    pub(crate) fn capped(&self) -> bool {
        self.keys_in_use >= i64::from(COUNTED_KEYS_MAXIMUM)
    }
}

/// Reads the run limits with a name after `after`, in name order: up to `size`
/// of them, and one more that says that another page follows.
///
/// Errors: a failed checkout or statement, or a row that does not decode.
pub(crate) async fn list_limits(
    pool: &CorePool,
    log: StatementLog,
    after: &str,
    size: u32,
) -> Result<Vec<ListedLimit>, BrokerError> {
    let stmt = &LIST_LIMITS;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, stmt, deadline).await?;
    let (rows_asked, counted_keys) = (i64::from(size) + 1, i64::from(COUNTED_KEYS_MAXIMUM));
    let bound = stmt
        .bind()
        .value(&after)
        .value(&rows_asked)
        .value(&counted_keys)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    rows.iter().map(listed_limit).collect()
}

fn reuse_of(micros: i64) -> Result<Duration, BrokerError> {
    u64::try_from(micros)
        .map(Duration::from_micros)
        .map_err(|_| {
            shape(format!(
                "the reuse time of {micros} microseconds is negative"
            ))
        })
}

fn shape(reason: String) -> BrokerError {
    BrokerError::RowDecode(RowDecodeError::Shape {
        statement: LIST_LIMITS.name(),
        reason,
    })
}

fn listed_limit(row: &Row) -> Result<ListedLimit, BrokerError> {
    let stmt = &LIST_LIMITS;
    let when_full = match column::<i16>(row, stmt, "when_full")? {
        1 => RunLimitWhenFull::Wait,
        2 => RunLimitWhenFull::Refuse,
        other => return Err(shape(format!("unknown when_full code {other}"))),
    };
    Ok(ListedLimit {
        name: column(row, stmt, "name")?,
        max_open: column(row, stmt, "max_open")?,
        when_full,
        key_field: column(row, stmt, "key_field")?,
        place_reuse: column::<Option<i64>>(row, stmt, "reuse_micros")?
            .map(reuse_of)
            .transpose()?,
        keys_in_use: column(row, stmt, "keys_in_use")?,
        full_keys: column(row, stmt, "full_keys")?,
        held: column(row, stmt, "held")?,
        cooling: column(row, stmt, "cooling")?,
        waiting: column(row, stmt, "waiting")?,
    })
}
