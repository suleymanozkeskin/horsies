//! The runs that hold or wait for the places of a run limit
//! (`limits().list_runs`).
//!
//! One page is one statement: holders first (by key, then place), then waiters
//! (by key, then arrival). The page and the feed position share one snapshot,
//! as in the run list.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::list_runs::summary::{decode_summary, RunSummary};
use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::history::identity::keys::{
    creating_run_limit_key_digest, input_field_limit_key_digest, no_creating_run_limit_key_digest,
};
use crate::history::reads::pages::{validate_page_size, PageRequestError};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::declarations::RunLimitScope;
use perennial_core_model::core::defaults::DEFINITION_NAME_MAX_BYTES;
use perennial_core_model::core::id_texts::{
    BinaryReader, FeedPositionText, PageCursorText, TextFormError, TextFormKind,
};

/// The format version and list tag of a limit run cursor.
const LIMIT_RUNS_CURSOR_VERSION: u8 = 1;
const LIMIT_RUNS_CURSOR_LIST_TAG: u8 = 30;

static LIST_LIMIT_RUNS: TypedStatement = TypedStatement::new(
    "ops_list_limit_runs",
    "WITH lim AS (SELECT l.run_limit_id, l.scope FROM perennial.perennial_run_limits l WHERE l.name = $1), \
          pos AS (SELECT next_position - 1 AS feed_position, \
                         (SELECT count(*) FROM lim) AS limits, \
                         (SELECT scope FROM lim) AS limit_scope \
                  FROM perennial.perennial_feed_counter), \
          members AS ( \
            SELECT p.holder_id AS run_id, p.holder_kind AS kind, 1::smallint AS role, \
                   p.key_digest, p.place::bigint AS ord, p.taken_from \
            FROM perennial.perennial_run_limit_places p \
            WHERE p.run_limit_id = (SELECT run_limit_id FROM lim) AND p.holder_id IS NOT NULL \
              AND ($2::uuid IS NULL OR p.key_digest = $2) \
              AND ($3::smallint IS NULL OR $3 = 1) \
            UNION ALL \
            SELECT w.subject_id, w.subject_kind, 2::smallint, w.key_digest, w.arrival_seq, \
                   NULL::timestamptz \
            FROM perennial.perennial_run_limit_waiters w \
            WHERE w.run_limit_id = (SELECT run_limit_id FROM lim) \
              AND ($2::uuid IS NULL OR w.key_digest = $2) \
              AND ($3::smallint IS NULL OR $3 = 2) \
          ), \
          d AS ( \
            SELECT * FROM members m \
            WHERE $4::smallint IS NULL OR (m.role, m.key_digest, m.ord) > ($4, $5::uuid, $6::bigint) \
            ORDER BY m.role, m.key_digest, m.ord \
            LIMIT $7::bigint \
          ), \
          page AS ( \
            SELECT d.role AS phase, d.ord AS key_xact, NULL::integer AS key_seq, d.kind, \
                   d.run_id AS run_id, coalesce(t.retention_class_id, w.retention_class_id) AS class, \
                   coalesce(tn.name, wf.name) AS name, v.version AS version, \
                   coalesce(t.sent_at, w.started_at) AS sent_at, q.state AS task_live_state, \
                   e.outcome AS task_end_outcome, w.state AS wf_state, \
                   wf.form AS form, w.pause_reason AS pause_reason, \
                   w.quarantine_reason AS q_reason, w.quarantine_event_seq AS q_event_seq, \
                   w.quarantined_at AS q_at, w.quarantine_detail AS q_detail, \
                   d.key_digest AS key_digest, d.taken_from AS taken_from \
            FROM d \
            LEFT JOIN perennial.perennial_task_runs t ON d.kind = 1 AND t.id = d.run_id \
            LEFT JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
            LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
            LEFT JOIN perennial.perennial_task_run_ends e \
              ON e.task_run_id = t.id AND e.retention_class_id = t.retention_class_id \
            LEFT JOIN perennial.perennial_workflow_runs w ON d.kind = 2 AND w.id = d.run_id \
            LEFT JOIN perennial.perennial_workflow_versions v \
              ON v.workflow_version_id = w.workflow_version_id \
            LEFT JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
          ) \
     SELECT pos.feed_position, pos.limits, pos.limit_scope, page.* \
     FROM pos LEFT JOIN page ON true \
     ORDER BY page.phase, page.key_digest, page.key_xact",
    &[
        ParameterType::Text,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

/// Which keys of a run limit a list reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitKeyFilter {
    /// Every key of the limit.
    EveryKey,
    /// The key of a limit keyed by a top-level input field: the value of the
    /// field. The core reads the field name that the limit declared and
    /// makes the key digest from the name and the value.
    InputValue(LimitKeyValue),
    /// The runs created by this run (a limit keyed by the creating run).
    CreatingRun(Uuid),
    /// The runs created outside any run (the same limit).
    CreatedByNoRun,
}

/// The value of the input field that keys a limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitKeyValue {
    /// A text key. Its plain canonical bytes are the compact JSON string.
    Text(String),
    /// An integer key. Its plain canonical bytes are the decimal digits.
    Int(i64),
}

impl LimitKeyValue {
    /// The plain canonical bytes of the value, as the writer of a keyed run
    /// makes them before any value codec.
    ///
    /// Errors: [`CanonicalKeyError`] when the text cannot be written as a
    /// JSON string.
    fn canonical_bytes(&self) -> Result<Vec<u8>, CanonicalKeyError> {
        let value = match self {
            Self::Text(text) => serde_json::Value::String(text.clone()),
            Self::Int(number) => serde_json::Value::Number((*number).into()),
        };
        perennial_core_model::core::keys::key_text::canonical_key_text_of_value(&value)
            .map(perennial_core_model::core::keys::key_text::CanonicalKeyText::into_bytes)
            .map_err(|cause| CanonicalKeyError {
                cause: cause.to_string(),
            })
    }
}

/// The text of a key value has no JSON form.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the limit key text cannot be written as a JSON string: {cause}")]
pub struct CanonicalKeyError {
    cause: String,
}

/// Which members of a key a list reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitRole {
    HoldsPlace,
    WaitsForPlace,
}

/// How a listed run stands at its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitStanding {
    /// The run holds place number `place`.
    HoldsPlace { place: i64 },
    /// The run waits at arrival number `arrival_seq`.
    WaitsForPlace { arrival_seq: i64 },
}

/// How a listed run stands at its key, with the time of its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberStanding {
    /// The run holds place number `place` since `taken_at`: the time from
    /// which it may run.
    HoldsPlace { place: i64, taken_at: DateTime<Utc> },
    /// The run waits at arrival number `arrival_seq`.
    WaitsForPlace { arrival_seq: i64 },
}

impl MemberStanding {
    /// The standing that the client API gives: it has no time. Pure.
    pub const fn without_time(self) -> LimitStanding {
        match self {
            Self::HoldsPlace { place, taken_at: _ } => LimitStanding::HoldsPlace { place },
            Self::WaitsForPlace { arrival_seq } => LimitStanding::WaitsForPlace { arrival_seq },
        }
    }
}

/// A listed holder or waiter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitedRun {
    pub summary: RunSummary,
    /// The digest of the limit key that the run holds or waits at.
    pub key_digest: Uuid,
    pub standing: MemberStanding,
}

/// Where the next page starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitRunsCursor {
    role: i16,
    key_digest: Uuid,
    ord: i64,
}

#[cfg(any(test, feature = "test-support"))]
impl LimitRunsCursor {
    /// A cursor of the list, for the tests of the wire.
    pub(crate) fn sample() -> Self {
        Self {
            role: 1,
            key_digest: Uuid::nil(),
            ord: 1,
        }
    }
}

impl LimitRunsCursor {
    /// The cursor's text form (`pc_...`).
    ///
    /// Errors: the text form cannot be built.
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut payload = vec![LIMIT_RUNS_CURSOR_VERSION, LIMIT_RUNS_CURSOR_LIST_TAG];
        payload.extend_from_slice(&self.role.to_be_bytes());
        payload.extend_from_slice(self.key_digest.as_bytes());
        payload.extend_from_slice(&self.ord.to_be_bytes());
        PageCursorText(payload).to_text()
    }

    /// The cursor of a text form.
    ///
    /// Errors: a malformed or newer text, a cursor of another list.
    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "limit run cursor version must be >= 1",
            }
            .into());
        }
        if version > LIMIT_RUNS_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        if reader.read_u8()? != LIMIT_RUNS_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let cursor = Self {
            role: reader.read_i16()?,
            key_digest: reader.read_uuid()?,
            ord: reader.read_i64()?,
        };
        reader.finish()?;
        Ok(cursor)
    }
}

/// One page request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitRunsRequest {
    pub limit_name: String,
    pub key: LimitKeyFilter,
    pub role: Option<LimitRole>,
    size: usize,
    pub after: Option<LimitRunsCursor>,
}

/// Why a request cannot be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LimitRunsRequestError {
    #[error(transparent)]
    Page(#[from] PageRequestError),
    #[error("limit name must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes, got {actual_bytes}")]
    NameOutOfRange { actual_bytes: usize },
}

impl LimitRunsRequest {
    /// A request for the page of `size` runs.
    ///
    /// Errors: a size outside 1 to `PAGE_MAXIMUM`; a name out of range.
    pub fn new(
        limit_name: &str,
        key: LimitKeyFilter,
        role: Option<LimitRole>,
        size: usize,
        after: Option<LimitRunsCursor>,
    ) -> Result<Self, LimitRunsRequestError> {
        validate_page_size(size)?;
        if limit_name.is_empty() || limit_name.len() > DEFINITION_NAME_MAX_BYTES {
            return Err(LimitRunsRequestError::NameOutOfRange {
                actual_bytes: limit_name.len(),
            });
        }
        Ok(Self {
            limit_name: limit_name.to_owned(),
            key,
            role,
            size,
            after,
        })
    }
}

/// One page of holders and waiters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitRunsPage {
    pub runs: Vec<LimitedRun>,
    pub next: Option<LimitRunsCursor>,
    pub position: FeedPositionText,
}

/// The answer of [`list_limit_runs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitRunsRead {
    Page(LimitRunsPage),
    /// No run limit has this name.
    NoSuchLimit {
        name: String,
    },
    /// The scope of the limit is not the input field, so a key value names
    /// no key of it.
    LimitHasNoKeyField {
        name: String,
    },
    /// The scope of the limit is not the creating run, so a creating-run key
    /// names no key of it.
    LimitNotKeyedByCreatingRun {
        name: String,
    },
}

/// Why [`list_limit_runs`] failed.
#[derive(Debug, thiserror::Error)]
pub enum LimitRunsError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    KeyValue(#[from] CanonicalKeyError),
}

static READ_LIMIT_KEYING: TypedStatement = TypedStatement::new(
    "ops_read_limit_keying",
    "SELECT scope, key_field FROM perennial.perennial_run_limits WHERE name = $1",
    &[ParameterType::Text],
);

/// The `scope` of a limit keyed by an input field (`RunLimitScope::InputField`).
const INPUT_FIELD_SCOPE_CODE: i16 = RunLimitScope::InputField as i16;
/// The `scope` of a limit keyed by the creating run (`RunLimitScope::CreatingRun`).
const CREATING_RUN_SCOPE_CODE: i16 = RunLimitScope::CreatingRun as i16;

/// The scope that the key of a read needs the limit to have. The page
/// statement reads the scope of the limit and the read refuses another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequiredScope {
    /// A key that every scope can have.
    AnyScope,
    CreatingRun,
}

/// What the key filter names for one limit.
enum KeyDigest {
    /// Every key: no digest filter.
    EveryKey,
    /// The one digest, of a key that every scope can have.
    One(Uuid),
    /// The one digest of a creating-run key. The page statement reads the
    /// scope of the limit and refuses a limit of another scope.
    OneCreatingRun(Uuid),
    /// The scope of the limit is not the input field.
    NoKeyField,
    /// No limit has the name.
    NoSuchLimit,
}

/// The digest of the key that `key` names for the limit `limit_name`. The
/// key field of the limit is read only for an input value key.
async fn key_digest_of(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    deadline: perennial_core_db::db::WorkDeadline,
    limit_name: &str,
    key: &LimitKeyFilter,
) -> Result<KeyDigest, LimitRunsError> {
    match key {
        LimitKeyFilter::EveryKey => Ok(KeyDigest::EveryKey),
        LimitKeyFilter::CreatingRun(run) => Ok(KeyDigest::OneCreatingRun(
            creating_run_limit_key_digest(*run),
        )),
        LimitKeyFilter::CreatedByNoRun => {
            Ok(KeyDigest::OneCreatingRun(no_creating_run_limit_key_digest()))
        }
        LimitKeyFilter::InputValue(value) => {
            let name = limit_name.to_owned();
            let read = READ_LIMIT_KEYING.bind().value(&name).finish();
            let rows = read_on(conn, log, &read, deadline)
                .await
                .map_err(BrokerError::from)?;
            let Some(row) = rows.first() else {
                return Ok(KeyDigest::NoSuchLimit);
            };
            let scope: i16 = column(row, &READ_LIMIT_KEYING, "scope").map_err(BrokerError::from)?;
            let field: Option<String> =
                column(row, &READ_LIMIT_KEYING, "key_field").map_err(BrokerError::from)?;
            match (scope == INPUT_FIELD_SCOPE_CODE, field) {
                (true, Some(field)) => Ok(KeyDigest::One(input_field_limit_key_digest(
                    limit_name,
                    &field,
                    &value.canonical_bytes()?,
                ))),
                (false, _) => Ok(KeyDigest::NoKeyField),
                (true, None) => Err(BrokerError::from(RowDecodeError::Shape {
                    statement: READ_LIMIT_KEYING.name(),
                    reason: format!(
                        "limit `{limit_name}` has scope {INPUT_FIELD_SCOPE_CODE} and no key field"
                    ),
                })
                .into()),
            }
        }
    }
}

/// Reads one page of the holders and waiters of a run limit.
///
/// Errors: [`LimitRunsError`]. Writes nothing.
///
/// A holder or waiter whose run row is absent is a row that does not decode
/// (its name is NULL).
pub async fn list_limit_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &LimitRunsRequest,
) -> Result<LimitRunsRead, LimitRunsError> {
    let deadline = pool.caller_work_deadline();
    let statement = &LIST_LIMIT_RUNS;
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let (digest, required_scope) =
        match key_digest_of(&mut conn, log, deadline, &request.limit_name, &request.key).await? {
            KeyDigest::EveryKey => (None, RequiredScope::AnyScope),
            KeyDigest::One(digest) => (Some(digest), RequiredScope::AnyScope),
            KeyDigest::OneCreatingRun(digest) => (Some(digest), RequiredScope::CreatingRun),
            KeyDigest::NoKeyField => {
                return Ok(LimitRunsRead::LimitHasNoKeyField {
                    name: request.limit_name.clone(),
                });
            }
            KeyDigest::NoSuchLimit => {
                return Ok(LimitRunsRead::NoSuchLimit {
                    name: request.limit_name.clone(),
                });
            }
        };
    Ok(read_page(&mut conn, log, deadline, request, digest, required_scope).await?)
}

/// The refusal that a key needs when the limit has another scope than the key
/// needs, or `None` when the scope fits. Pure.
fn scope_refusal(
    required_scope: RequiredScope,
    limit_scope: i16,
    limit_name: &str,
) -> Option<LimitRunsRead> {
    let name = limit_name.to_owned();
    match (required_scope, limit_scope) {
        (RequiredScope::CreatingRun, scope) if scope != CREATING_RUN_SCOPE_CODE => {
            Some(LimitRunsRead::LimitNotKeyedByCreatingRun { name })
        }
        (RequiredScope::AnyScope | RequiredScope::CreatingRun, _) => None,
    }
}

/// Reads the page of `request` at the key digest `digest` (`None`: every
/// key). `required_scope` is the scope that the key needs: a limit of another
/// scope answers [`LimitRunsRead::LimitNotKeyedByCreatingRun`].
async fn read_page(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    deadline: perennial_core_db::db::WorkDeadline,
    request: &LimitRunsRequest,
    digest: Option<Uuid>,
    required_scope: RequiredScope,
) -> Result<LimitRunsRead, BrokerError> {
    let statement = &LIST_LIMIT_RUNS;
    let role = request.role.map(|role| match role {
        LimitRole::HoldsPlace => 1_i16,
        LimitRole::WaitsForPlace => 2_i16,
    });
    let (after_role, after_key, after_ord) = match request.after {
        None => (None, None, None),
        Some(cursor) => (Some(cursor.role), Some(cursor.key_digest), Some(cursor.ord)),
    };
    let limit = i64::try_from(request.size + 1)
        .unwrap_or_else(|_| panic!("page size {} passes i64", request.size));
    let bound = statement
        .bind()
        .value(&request.limit_name)
        .value(&digest)
        .value(&role)
        .value(&after_role)
        .value(&after_key)
        .value(&after_ord)
        .value(&limit)
        .finish();
    let rows = read_on(conn, log, &bound, deadline).await?;
    let first = rows.first().ok_or(RowDecodeError::Shape {
        statement: statement.name(),
        reason: "no feed counter row: the feed was never seeded".to_owned(),
    })?;
    let limits: i64 = column(first, statement, "limits")?;
    if limits == 0 {
        return Ok(LimitRunsRead::NoSuchLimit {
            name: request.limit_name.clone(),
        });
    }
    let limit_scope: i16 = column(first, statement, "limit_scope")?;
    if let Some(refusal) = scope_refusal(required_scope, limit_scope, &request.limit_name) {
        return Ok(refusal);
    }
    let position: i64 = column(first, statement, "feed_position")?;
    let mut runs = Vec::new();
    for row in &rows {
        let Some(summary) = decode_summary(statement, row)? else {
            continue;
        };
        let phase: i16 = column(row, statement, "phase")?;
        let ord: i64 = column(row, statement, "key_xact")?;
        let taken_at: Option<DateTime<Utc>> = column(row, statement, "taken_from")?;
        let standing =
            member_standing_of(phase, ord, taken_at).map_err(|reason| RowDecodeError::Shape {
                statement: statement.name(),
                reason,
            })?;
        runs.push(LimitedRun {
            summary,
            key_digest: column(row, statement, "key_digest")?,
            standing,
        });
    }
    let more = runs.len() > request.size;
    runs.truncate(request.size);
    let next = match (more, runs.last()) {
        (true, Some(last)) => Some(cursor_after(last)),
        (true, None) | (false, _) => None,
    };
    Ok(LimitRunsRead::Page(LimitRunsPage {
        runs,
        next,
        position: FeedPositionText::end_of_group(position),
    }))
}

/// The standing of a limit member from its stored `role` (1 holds a place, 2
/// waits for one), its order number `ord` and the time of its place. Pure.
///
/// Errors: the text of the shape error for a role that is neither, and for a
/// holder with no time.
pub(super) fn member_standing_of(
    role: i16,
    ord: i64,
    taken_at: Option<DateTime<Utc>>,
) -> Result<MemberStanding, String> {
    match (role, taken_at) {
        (1, Some(taken_at)) => Ok(MemberStanding::HoldsPlace {
            place: ord,
            taken_at,
        }),
        (1, None) => Err(format!("the holder of place {ord} has no time of its place")),
        (2, _) => Ok(MemberStanding::WaitsForPlace { arrival_seq: ord }),
        (other, _) => Err(format!(
            "a limit member has the role {other}, which is not 1 (holds a place) or 2 (waits for one)"
        )),
    }
}

fn cursor_after(last: &LimitedRun) -> LimitRunsCursor {
    let (role, ord) = match last.standing {
        MemberStanding::HoldsPlace { place, .. } => (1, place),
        MemberStanding::WaitsForPlace { arrival_seq } => (2, arrival_seq),
    };
    LimitRunsCursor {
        role,
        key_digest: last.key_digest,
        ord,
    }
}
