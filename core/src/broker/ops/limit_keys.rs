//! The busiest keys of a run limit: the keys that hold, cool or wait, with the
//! input of one run of each key, from which a reader can take the text of the
//! key. The database keeps the digest of a key only.
//!
//! Two statements, whatever the number of runs in the lines. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::value_codec::{value_tree_root, CodecRoot};

/// The most keys in use that one read ranks. Engine tuning: the database has
/// no index in the order of the wait, so the read looks at the first waiter of
/// each key in use. A limit with more keys in use says that its list is cut.
pub(crate) const RANKED_KEYS_MAXIMUM: u32 = 10_000;

/// The keys in use, the longest wait first. A key is in use while a run holds
/// or awaits a place, or while a place cools down (`idle_from` is the last
/// time at which a place of an idle key is free again).
static LIST_BUSIEST_KEYS: TypedStatement = TypedStatement::new(
    "limit_keys_list_busiest",
    "WITH used AS MATERIALIZED ( \
         SELECT k.run_limit_id, k.key_digest, k.holders, k.waiters, l.max_open, l.key_field, \
                l.scope \
           FROM perennial.perennial_run_limits l \
           JOIN perennial.perennial_run_limit_keys k ON k.run_limit_id = l.run_limit_id \
          WHERE l.name = $1 \
            AND (k.idle_from IS NULL OR k.idle_from > perennial.perennial_now()) \
          LIMIT $2 \
     ), \
     ranked AS ( \
         SELECT u.*, w.subject_id, w.subject_kind, w.parked_at, count(*) OVER () AS keys_read \
           FROM used u \
           LEFT JOIN LATERAL ( \
               SELECT f.subject_id, f.subject_kind, coalesce(q.parked_at, x.parked_at) AS parked_at \
                 FROM (SELECT r.subject_id, r.subject_kind \
                         FROM perennial.perennial_run_limit_waiters r \
                        WHERE r.run_limit_id = u.run_limit_id AND r.key_digest = u.key_digest \
                        ORDER BY r.arrival_seq LIMIT 1) f \
                 LEFT JOIN perennial.perennial_attempt_queue q \
                   ON f.subject_kind = 1 AND q.task_run_id = f.subject_id \
                 LEFT JOIN perennial.perennial_wake_up_queue x \
                   ON f.subject_kind = 2 AND x.workflow_run_id = f.subject_id) w ON true \
          ORDER BY w.parked_at NULLS LAST, u.waiters DESC, u.holders DESC, u.key_digest \
          LIMIT $3 \
     ) \
     SELECT r.key_digest, r.key_field, r.scope, r.max_open, r.waiters, r.parked_at, r.keys_read, \
            perennial.perennial_now() AS as_of, p.held, p.cooling, \
            coalesce(p.holder_id, r.subject_id) AS member_id \
       FROM ranked r \
       CROSS JOIN LATERAL ( \
           SELECT count(*) FILTER (WHERE c.taken_from <= perennial.perennial_now())::int4 AS held, \
                  count(*) FILTER (WHERE coalesce(c.taken_from, c.reuse_from) \
                                         > perennial.perennial_now())::int4 AS cooling, \
                  (array_agg(c.holder_id ORDER BY c.place) \
                      FILTER (WHERE c.holder_id IS NOT NULL))[1] AS holder_id \
             FROM perennial.perennial_run_limit_places c \
            WHERE c.run_limit_id = r.run_limit_id AND c.key_digest = r.key_digest) p \
      ORDER BY r.parked_at NULLS LAST, r.waiters DESC, r.holders DESC, r.key_digest",
    &[ParameterType::Text, ParameterType::Int8, ParameterType::Int8],
);

/// The stored inputs of the runs `$1`, without the bytes of an input over
/// `$2`, and the ids that name the root of the codec of each run.
static READ_MEMBER_INPUTS: TypedStatement = TypedStatement::new(
    "limit_keys_read_member_inputs",
    "SELECT m.id, t.rerun_root_task_run_id, \
            (SELECT o.root_workflow_run_id FROM perennial.perennial_workflow_runs o \
              WHERE o.id = t.workflow_run_id LIMIT 1) AS root_workflow_run_id, \
            CASE WHEN octet_length(t.input) <= $2 THEN t.input END AS input \
       FROM unnest($1::uuid[]) AS m(id) \
       JOIN LATERAL (SELECT r.rerun_root_task_run_id, r.workflow_run_id, r.input \
                       FROM perennial.perennial_task_runs r WHERE r.id = m.id LIMIT 1) t ON true \
     UNION ALL \
     SELECT m.id, NULL, w.root_workflow_run_id, \
            CASE WHEN octet_length(w.input) <= $2 THEN w.input END \
       FROM unnest($1::uuid[]) AS m(id) \
       JOIN LATERAL (SELECT r.root_workflow_run_id, r.input \
                       FROM perennial.perennial_workflow_runs r WHERE r.id = m.id LIMIT 1) w ON true",
    &[ParameterType::UuidArray, ParameterType::Int4],
);

/// What the limit is keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyScope {
    /// One key for the whole limit.
    WholeLimit,
    /// The value of this top-level field of the input.
    InputField(String),
    /// The run that created the limited run.
    CreatingRun,
}

/// The input of one run that holds or awaits a place of a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MemberInput {
    /// The stored bytes, and the root of the codec that wrote them.
    Stored { bytes: Vec<u8>, root: CodecRoot },
    /// The input is over the bound of the read.
    TooLarge,
    /// No run holds or awaits a place: the places of the key only cool down.
    NoRun,
    /// Retention dropped the run after the read of the keys.
    RunGone,
}

/// One key in use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BusyKey {
    pub key_digest: Uuid,
    /// The places whose holder may run.
    pub held: i32,
    /// The places that no run may use yet.
    pub cooling: i32,
    pub waiters: i32,
    /// When the first run of the line began to wait. `None`: the line is
    /// empty.
    pub waits_since: Option<DateTime<Utc>>,
    pub member: MemberInput,
}

/// The busiest keys of a limit, the longest wait first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BusiestKeys {
    pub scope: KeyScope,
    pub max_open: i32,
    pub as_of: DateTime<Utc>,
    pub keys: Vec<BusyKey>,
    /// Whether keys in use are left out.
    pub more: bool,
}

/// One row of the first statement, before the input of its member is read.
struct RankedKey {
    key: BusyKey,
    member_id: Option<Uuid>,
}

/// Reads the `size` busiest keys of the limit `limit_name`, with member inputs
/// of at most `input_bytes` stored bytes.
///
/// `None`: the limit has no key in use, or no limit has the name. Errors: a
/// failed checkout or statement, or a row that does not decode.
pub(crate) async fn read_busiest_keys(
    pool: &CorePool,
    log: StatementLog,
    limit_name: &str,
    size: u32,
    input_bytes: i32,
) -> Result<Option<BusiestKeys>, BrokerError> {
    let stmt = &LIST_BUSIEST_KEYS;
    let (ranked_limit, listed_limit) = (i64::from(RANKED_KEYS_MAXIMUM) + 1, i64::from(size));
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, stmt, deadline).await?;
    let bound = stmt
        .bind()
        .value(&limit_name)
        .value(&ranked_limit)
        .value(&listed_limit)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let keys_read: i64 = column(first, stmt, "keys_read")?;
    let (scope, max_open, as_of) = (
        scope_of(
            column(first, stmt, "scope")?,
            column(first, stmt, "key_field")?,
        )?,
        column(first, stmt, "max_open")?,
        column(first, stmt, "as_of")?,
    );
    let ranked = rows.iter().map(ranked_key).collect::<Result<Vec<_>, _>>()?;
    let members: Vec<Uuid> = match scope {
        KeyScope::InputField(_) => ranked.iter().filter_map(|key| key.member_id).collect(),
        // The key of such a limit is no value of an input.
        KeyScope::WholeLimit | KeyScope::CreatingRun => Vec::new(),
    };
    let stmt = &READ_MEMBER_INPUTS;
    let bound = stmt.bind().value(&members).value(&input_bytes).finish();
    let inputs = read_on(&mut conn, log, &bound, deadline).await?;
    let mut inputs = inputs
        .iter()
        .map(member_input)
        .collect::<Result<HashMap<_, _>, _>>()?;
    let more = keys_read > i64::try_from(ranked.len()).unwrap_or(i64::MAX);
    let keys = ranked
        .into_iter()
        .map(|RankedKey { mut key, member_id }| {
            if let Some(id) = member_id {
                key.member = inputs.remove(&id).unwrap_or(MemberInput::RunGone);
            }
            key
        })
        .collect();
    Ok(Some(BusiestKeys {
        scope,
        max_open,
        as_of,
        keys,
        more,
    }))
}

fn scope_of(code: i16, key_field: Option<String>) -> Result<KeyScope, BrokerError> {
    match (code, key_field) {
        (1, None) => Ok(KeyScope::WholeLimit),
        (2, Some(field)) => Ok(KeyScope::InputField(field)),
        (3, None) => Ok(KeyScope::CreatingRun),
        (code, field) => Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: LIST_BUSIEST_KEYS.name(),
            reason: format!("a run limit has the scope {code} and the key field {field:?}"),
        })),
    }
}

fn ranked_key(row: &perennial_core_db::db::Row) -> Result<RankedKey, RowDecodeError> {
    let stmt = &LIST_BUSIEST_KEYS;
    Ok(RankedKey {
        key: BusyKey {
            key_digest: column(row, stmt, "key_digest")?,
            held: column(row, stmt, "held")?,
            cooling: column(row, stmt, "cooling")?,
            waiters: column(row, stmt, "waiters")?,
            waits_since: column(row, stmt, "parked_at")?,
            member: MemberInput::NoRun,
        },
        member_id: column(row, stmt, "member_id")?,
    })
}

fn member_input(row: &perennial_core_db::db::Row) -> Result<(Uuid, MemberInput), RowDecodeError> {
    let stmt = &READ_MEMBER_INPUTS;
    let id: Uuid = column(row, stmt, "id")?;
    let input: Option<Vec<u8>> = column(row, stmt, "input")?;
    let root = value_tree_root(
        column(row, stmt, "root_workflow_run_id")?,
        column(row, stmt, "rerun_root_task_run_id")?,
        id,
    );
    let member = match input {
        Some(bytes) => MemberInput::Stored { bytes, root },
        None => MemberInput::TooLarge,
    };
    Ok((id, member))
}
