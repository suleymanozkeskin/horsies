//! The quarantined run list: the current quarantines of workflow runs, read
//! from `perennial_workflow_run_quarantines` by its primary key (reason,
//! version, quarantine time, run), in pages of that order.
//!
//! A repair loop takes its bound from the database clock
//! (`crate::broker::ops::database_time`)
//! after its fix is deployed, and lists the quarantines before it: a
//! quarantine at or after the bound began after the read, and the next loop
//! takes it. Each listed run names its current quarantine id, which the
//! compare-and-swap unblock of that run names.
//!
//! One statement reads a page with the run facts of each row (the state, the
//! stored detail), so the page is one snapshot: a quarantine row and its run
//! row are written in one transaction.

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

use super::{QuarantineDetail, QuarantineStanding, QuarantinedState};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::reads::pages::{validate_page_size, PageRequestError};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::catalog::{PauseReason, QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::id_texts::{
    BinaryReader, PageCursorText, TextFormError, TextFormKind,
};

/// The format version of a quarantined run list cursor.
const QUARANTINED_LIST_CURSOR_VERSION: u8 = 1;
/// The list tag of a quarantined run list cursor (each list has its own).
const QUARANTINED_LIST_CURSOR_LIST_TAG: u8 = 5;

/// The columns of a page row: the quarantine row, then its run facts.
macro_rules! page_columns {
    () => {
        "q.quarantine_reason, q.workflow_version_id, q.quarantined_at, \
         q.workflow_run_id, q.quarantine_event_seq, q.retention_class_id, \
         w.state, w.quarantine_event_seq AS run_quarantine_event_seq, \
         w.quarantine_detail, w.started_at, w.pause_reason, v.version, wf.name AS workflow_name, \
         wf.form AS workflow_form"
    };
}

/// The head of a statement that reads its page beside the feed position of
/// the same snapshot: the page is the CTE `page`.
macro_rules! positioned_head {
    () => {
        "WITH pos AS (SELECT next_position - 1 AS feed_position \
                      FROM perennial.perennial_feed_counter), \
              page AS ( "
    };
}

/// The tail of such a statement: one row for every row of the page, or one
/// row of NULLs beside the feed position for an empty page.
macro_rules! positioned_tail {
    () => {
        " ) SELECT pos.feed_position, page.* FROM pos LEFT JOIN page ON true \
          ORDER BY page.quarantine_reason, page.workflow_version_id, page.quarantined_at, \
                   page.workflow_run_id"
    };
}

static LIST_QUARANTINED_OF_VERSIONS: TypedStatement = TypedStatement::new(
    "quarantined_runs_of_versions",
    concat!(
        positioned_head!(),
        "SELECT ",
        page_columns!(),
        " FROM ( \
             SELECT * FROM perennial.perennial_workflow_run_quarantines q \
             WHERE q.quarantine_reason = ANY ($1::smallint[]) \
               AND q.workflow_version_id = ANY ($2::integer[]) \
               AND q.quarantined_at < coalesce($3::timestamptz, 'infinity'::timestamptz) \
               AND (q.quarantine_reason, q.workflow_version_id, q.quarantined_at, q.workflow_run_id) \
                   > ($4::smallint, $5::integer, $6::timestamptz, $7::uuid) \
             ORDER BY q.quarantine_reason, q.workflow_version_id, q.quarantined_at, q.workflow_run_id \
             LIMIT $8 \
         ) q \
         LEFT JOIN perennial.perennial_workflow_runs w \
           ON w.id = q.workflow_run_id AND w.retention_class_id = q.retention_class_id \
         JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = q.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
         ORDER BY q.quarantine_reason, q.workflow_version_id, q.quarantined_at, q.workflow_run_id",
        positioned_tail!()
    ),
    &[
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::Timestamptz,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
        ParameterType::Int8,
    ],
);

/// The first of the runs `$1`, in the order of the array, that is quarantined
/// now. The table has one narrow row per current quarantine and no index that
/// starts with the run, so the plan reads it once, whatever the length of the
/// array.
static FIRST_QUARANTINED_OF: TypedStatement = TypedStatement::new(
    "quarantined_runs_first_of",
    "SELECT given.id \
     FROM unnest($1::uuid[]) WITH ORDINALITY AS given(id, place) \
     JOIN perennial.perennial_workflow_run_quarantines q ON q.workflow_run_id = given.id \
     ORDER BY given.place LIMIT 1",
    &[ParameterType::UuidArray],
);

static LIST_QUARANTINED_OF_EVERY_VERSION: TypedStatement = TypedStatement::new(
    "quarantined_runs_of_every_version",
    concat!(
        positioned_head!(),
        "SELECT ",
        page_columns!(),
        " FROM ( \
             SELECT * FROM perennial.perennial_workflow_run_quarantines q \
             WHERE q.quarantine_reason = ANY ($1::smallint[]) \
               AND q.quarantined_at < coalesce($2::timestamptz, 'infinity'::timestamptz) \
               AND (q.quarantine_reason, q.workflow_version_id, q.quarantined_at, q.workflow_run_id) \
                   > ($3::smallint, $4::integer, $5::timestamptz, $6::uuid) \
             ORDER BY q.quarantine_reason, q.workflow_version_id, q.quarantined_at, q.workflow_run_id \
             LIMIT $7 \
         ) q \
         LEFT JOIN perennial.perennial_workflow_runs w \
           ON w.id = q.workflow_run_id AND w.retention_class_id = q.retention_class_id \
         JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = q.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
         ORDER BY q.quarantine_reason, q.workflow_version_id, q.quarantined_at, q.workflow_run_id",
        positioned_tail!()
    ),
    &[
        ParameterType::Int2Array,
        ParameterType::Timestamptz,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Uuid,
        ParameterType::Int8,
    ],
);

static RESOLVE_VERSIONS: TypedStatement = TypedStatement::new(
    "quarantined_runs_resolve_versions",
    "SELECT v.workflow_version_id \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
     WHERE wf.name = $1 AND ($2::smallint IS NULL OR v.version = $2) \
     ORDER BY v.workflow_version_id",
    &[ParameterType::Text, ParameterType::Int2],
);

/// The reasons that a list reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReasonFilter {
    /// Every reason.
    Every,
    /// Only these reasons (an empty list reads no run).
    Only(Vec<QuarantineReason>),
}

/// The workflow versions that a list reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionFilter {
    /// Every version of every workflow.
    Every,
    /// Every version of one workflow name (a name that is not registered reads
    /// no run).
    OfName(String),
    /// One version of one workflow (a version that is not registered reads no
    /// run).
    One { workflow_name: String, version: i16 },
}

/// The time bound of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantinedBefore {
    /// Every current quarantine.
    NoBound,
    /// Only the quarantines whose time is before this time.
    Before(DateTime<Utc>),
}

/// The position after the last row of a page: its primary key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuarantinedRunCursor {
    pub reason: QuarantineReason,
    pub workflow_version_id: i32,
    pub quarantined_at: DateTime<Utc>,
    pub workflow_run_id: Uuid,
}

/// One page request of the list: its filters, its size (1 to `PAGE_MAXIMUM`)
/// and where it starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedRunListRequest {
    pub reasons: ReasonFilter,
    pub versions: VersionFilter,
    pub before: QuarantinedBefore,
    size: usize,
    after: Option<QuarantinedRunCursor>,
}

impl QuarantinedRunListRequest {
    /// The first page of every current quarantine.
    ///
    /// Errors: a size outside 1 to `PAGE_MAXIMUM`.
    pub fn first(size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            reasons: ReasonFilter::Every,
            versions: VersionFilter::Every,
            before: QuarantinedBefore::NoBound,
            size,
            after: None,
        })
    }

    /// The page after `cursor`, with the filters of `self`.
    ///
    /// Errors: a size outside 1 to `PAGE_MAXIMUM`.
    pub fn next(
        &self,
        cursor: QuarantinedRunCursor,
        size: usize,
    ) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: Some(cursor),
            ..self.clone()
        })
    }
}

/// The current quarantine of a listed run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedQuarantine {
    /// The quarantine id that an unblock of this quarantine names.
    pub id: QuarantineId,
    /// The detail; its reason is the quarantine's reason.
    pub detail: QuarantineDetail,
    /// The time that the quarantining transaction read under the run's lock.
    pub since: DateTime<Utc>,
}

/// One run of a page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedRun {
    pub run: WorkflowRunLocation,
    pub workflow_name: String,
    /// The form of the workflow of the run.
    pub form: WorkflowForm,
    /// Why the run is paused: set for a run that is quarantined while paused.
    pub pause_reason: Option<PauseReason>,
    pub version: i16,
    pub workflow_version_id: i32,
    pub state: QuarantinedState,
    pub started_at: DateTime<Utc>,
    pub quarantine: ListedQuarantine,
}

/// One page of the list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedRunPage {
    /// The feed position of the snapshot that read the page.
    pub position: i64,
    pub runs: Vec<QuarantinedRun>,
    /// The cursor of the next page; `None` after the last page.
    pub next: Option<QuarantinedRunCursor>,
}

/// Reads one page of the list.
///
/// Errors: a failed statement or a row that does not decode
/// ([`BrokerError`]); a stored detail that does not decode is a row that does
/// not decode. A quarantine row whose run row is absent or holds another
/// quarantine ([`BrokerError::ReadContract`], with the quarantine and the run).
pub async fn list_quarantined_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &QuarantinedRunListRequest,
) -> Result<QuarantinedRunPage, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_QUARANTINED_OF_VERSIONS, deadline).await?;
    let reasons: Vec<i16> = match &request.reasons {
        ReasonFilter::Every => QuarantineReason::ALL
            .iter()
            .map(|r| r.to_db_code())
            .collect(),
        ReasonFilter::Only(only) => only.iter().map(|r| r.to_db_code()).collect(),
    };
    let start = PageStart::of(request.after);
    let before = match request.before {
        QuarantinedBefore::NoBound => None,
        QuarantinedBefore::Before(at) => Some(at),
    };
    let limit = i64::try_from(request.size + 1)
        .unwrap_or_else(|_| panic!("page size {} passes i64", request.size));
    let (statement, rows) = match version_ids(&mut conn, log, &request.versions, deadline).await? {
        None => {
            let bound = LIST_QUARANTINED_OF_EVERY_VERSION
                .bind()
                .value(&reasons)
                .value(&before)
                .value(&start.reason)
                .value(&start.version)
                .value(&start.at)
                .value(&start.run)
                .value(&limit)
                .finish();
            let rows = read_on(&mut conn, log, &bound, deadline).await?;
            (&LIST_QUARANTINED_OF_EVERY_VERSION, rows)
        }
        Some(ids) => {
            let bound = LIST_QUARANTINED_OF_VERSIONS
                .bind()
                .value(&reasons)
                .value(&ids)
                .value(&before)
                .value(&start.reason)
                .value(&start.version)
                .value(&start.at)
                .value(&start.run)
                .value(&limit)
                .finish();
            let rows = read_on(&mut conn, log, &bound, deadline).await?;
            (&LIST_QUARANTINED_OF_VERSIONS, rows)
        }
    };
    page_of(statement, &rows, request.size)
}

/// The first of `runs`, in their order, that is quarantined now; `None` when
/// none is. One statement, and none for an empty list.
///
/// Errors: a failed statement or a row that does not decode
/// ([`BrokerError`]).
pub(crate) async fn first_quarantined_of(
    pool: &CorePool,
    log: StatementLog,
    runs: &[Uuid],
) -> Result<Option<Uuid>, BrokerError> {
    if runs.is_empty() {
        return Ok(None);
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &FIRST_QUARANTINED_OF, deadline).await?;
    let bound = FIRST_QUARANTINED_OF.bind().value(&runs).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let first = rows
        .first()
        .map(|row| column(row, &FIRST_QUARANTINED_OF, "id"))
        .transpose()?;
    Ok(first)
}

/// The version ids of a version filter: `None` for every version.
async fn version_ids(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    versions: &VersionFilter,
    deadline: perennial_core_db::db::WorkDeadline,
) -> Result<Option<Vec<i32>>, BrokerError> {
    let (name, version) = match versions {
        VersionFilter::Every => return Ok(None),
        VersionFilter::OfName(name) => (name, None),
        VersionFilter::One {
            workflow_name,
            version,
        } => (workflow_name, Some(*version)),
    };
    let bound = RESOLVE_VERSIONS.bind().value(name).value(&version).finish();
    let rows = read_on(conn, log, &bound, deadline).await?;
    let ids = rows
        .iter()
        .map(|row| column(row, &RESOLVE_VERSIONS, "workflow_version_id"))
        .collect::<Result<Vec<i32>, RowDecodeError>>()?;
    Ok(Some(ids))
}

/// Where a page starts: after its cursor, or before every row (reason 0 is
/// below every stored reason, whose CHECK is 1 to 19, so the row comparison
/// passes every row whatever the other three values are).
struct PageStart {
    reason: i16,
    version: i32,
    at: DateTime<Utc>,
    run: Uuid,
}

impl PageStart {
    fn of(after: Option<QuarantinedRunCursor>) -> Self {
        match after {
            Some(cursor) => Self {
                reason: cursor.reason.to_db_code(),
                version: cursor.workflow_version_id,
                at: cursor.quarantined_at,
                run: cursor.workflow_run_id,
            },
            None => Self {
                reason: 0,
                version: 0,
                at: DateTime::<Utc>::UNIX_EPOCH,
                run: Uuid::nil(),
            },
        }
    }
}

/// The page of up to `size` rows, with the cursor of the next page when the
/// statement returned one more row, and the feed position of its snapshot.
/// An empty page is one row of NULLs beside the position. Pure.
fn page_of(
    statement: &TypedStatement,
    rows: &[Row],
    size: usize,
) -> Result<QuarantinedRunPage, BrokerError> {
    let first = rows.first().ok_or(RowDecodeError::NoRow {
        statement: statement.name(),
    })?;
    let position: i64 = column(first, statement, "feed_position")?;
    let mut listed: Vec<&Row> = Vec::with_capacity(rows.len());
    for row in rows {
        let run: Option<Uuid> = column(row, statement, "workflow_run_id")?;
        if run.is_some() {
            listed.push(row);
        }
    }
    let runs = listed
        .iter()
        .take(size)
        .map(|row| listed_run(statement, row))
        .collect::<Result<Vec<_>, BrokerError>>()?;
    let next = match (listed.len() > size, runs.last()) {
        (true, Some(last)) => Some(QuarantinedRunCursor {
            reason: last.quarantine.detail.reason(),
            workflow_version_id: last.workflow_version_id,
            quarantined_at: last.quarantine.since,
            workflow_run_id: last.run.workflow_run_id,
        }),
        (true, None) | (false, _) => None,
    };
    Ok(QuarantinedRunPage {
        position,
        runs,
        next,
    })
}

/// One row of a page. Pure.
///
/// Errors: a column that does not decode; an absent run row, a run row that is
/// not in a quarantined state or holds another quarantine, a stored detail
/// whose reason is not the row's reason ([`BrokerError::ReadContract`]).
fn listed_run(statement: &TypedStatement, row: &Row) -> Result<QuarantinedRun, BrokerError> {
    let run_id: Uuid = column(row, statement, "workflow_run_id")?;
    let event_seq: i64 = column(row, statement, "quarantine_event_seq")?;
    let reason_code: i16 = column(row, statement, "quarantine_reason")?;
    let quarantine = || format!("quarantine {event_seq} of workflow run {run_id}");
    let reason = QuarantineReason::from_db_code(reason_code)
        .ok_or_else(|| ContractBreach::outside_its_set(quarantine(), "reason", reason_code))?;
    let state_code: Option<i16> = column(row, statement, "state")?;
    let run_event_seq: Option<i64> = column(row, statement, "run_quarantine_event_seq")?;
    let state_code =
        state_code.ok_or_else(|| ContractBreach::fact_missing(quarantine(), "run row"))?;
    if run_event_seq != Some(event_seq) {
        return Err(ContractBreach::impossible(
            quarantine(),
            format!("it is the current one, and the run row names {run_event_seq:?}"),
        )
        .into());
    }
    let state = quarantined_state(run_id, state_code)?;
    let stored: Vec<u8> = column(row, statement, "quarantine_detail")?;
    let detail = QuarantineDetail::decode(&stored).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("workflow run {run_id}: {cause}"),
        })
    })?;
    if detail.reason() != reason {
        return Err(ContractBreach::impossible(
            quarantine(),
            format!(
                "its row has the reason {reason:?} and its stored detail {:?}",
                detail.reason()
            ),
        )
        .into());
    }
    Ok(QuarantinedRun {
        run: WorkflowRunLocation {
            workflow_run_id: run_id,
            retention_class_id: column(row, statement, "retention_class_id")?,
        },
        workflow_name: column(row, statement, "workflow_name")?,
        form: stored_form(statement, row, run_id)?,
        pause_reason: stored_pause_reason(statement, row, run_id)?,
        version: column(row, statement, "version")?,
        workflow_version_id: column(row, statement, "workflow_version_id")?,
        state,
        started_at: column(row, statement, "started_at")?,
        quarantine: ListedQuarantine {
            id: QuarantineId::from_event_seq(event_seq),
            detail,
            since: column(row, statement, "quarantined_at")?,
        },
    })
}

/// The form of the workflow of a listed run.
fn stored_form(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
) -> Result<WorkflowForm, BrokerError> {
    let code: i16 = column(row, statement, "workflow_form")?;
    WorkflowForm::from_i16(code).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("workflow run {run_id}: {cause}"),
        })
    })
}

/// The reason that a listed run is paused, when it is.
fn stored_pause_reason(
    statement: &TypedStatement,
    row: &Row,
    run_id: Uuid,
) -> Result<Option<PauseReason>, BrokerError> {
    let code: Option<i16> = column(row, statement, "pause_reason")?;
    match code {
        None => Ok(None),
        Some(code) => PauseReason::from_db_code(code).map(Some).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("workflow run {run_id}: pause reason {code}"),
            })
        }),
    }
}

/// The quarantined state of a listed run's state code. Pure.
///
/// Errors: a code that is no run state, or a state that is not quarantined
/// while its current quarantine row exists.
fn quarantined_state(run_id: Uuid, code: i16) -> Result<QuarantinedState, ContractBreach> {
    let run = || format!("workflow run {run_id}");
    let state = WorkflowRunState::from_db_code(code)
        .ok_or_else(|| ContractBreach::outside_its_set(run(), "state", code))?;
    match QuarantineStanding::of(state) {
        QuarantineStanding::Quarantined(quarantined) => Ok(quarantined),
        QuarantineStanding::RunsWakeUps(_) | QuarantineStanding::Ended(_) => {
            Err(ContractBreach::impossible(
                run(),
                format!("it is {state:?} and has a current quarantine row"),
            ))
        }
    }
}

impl QuarantinedRunCursor {
    /// The cursor's text form (`pc_...`).
    ///
    /// Errors: as the page cursor text form.
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut payload = Vec::with_capacity(32);
        payload.push(QUARANTINED_LIST_CURSOR_VERSION);
        payload.push(QUARANTINED_LIST_CURSOR_LIST_TAG);
        payload.extend_from_slice(&self.reason.to_db_code().to_be_bytes());
        payload.extend_from_slice(&self.workflow_version_id.to_be_bytes());
        payload.extend_from_slice(&self.quarantined_at.timestamp_micros().to_be_bytes());
        payload.extend_from_slice(self.workflow_run_id.as_bytes());
        PageCursorText(payload).to_text()
    }

    /// The cursor of a text form.
    ///
    /// Errors: a malformed or newer text, a cursor of another list.
    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        let malformed = |reason: &'static str| TextFormError::Malformed {
            expected: TextFormKind::PageCursor,
            reason,
        };
        match version {
            0 => return Err(malformed("quarantined run list cursor version must be >= 1").into()),
            QUARANTINED_LIST_CURSOR_VERSION => {}
            newer => {
                return Err(TextFormError::NewerFormat {
                    expected: TextFormKind::PageCursor,
                    version: newer,
                }
                .into())
            }
        }
        if reader.read_u8()? != QUARANTINED_LIST_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let reason = QuarantineReason::from_db_code(reader.read_i16()?)
            .ok_or_else(|| malformed("quarantined run list cursor names no quarantine reason"))?;
        let workflow_version_id = reader.read_i32()?;
        let quarantined_at = DateTime::<Utc>::from_timestamp_micros(reader.read_i64()?)
            .ok_or_else(|| malformed("quarantined run list cursor time is out of range"))?;
        let workflow_run_id = reader.read_uuid()?;
        reader.finish()?;
        Ok(Self {
            reason,
            workflow_version_id,
            quarantined_at,
            workflow_run_id,
        })
    }
}

#[cfg(test)]
#[path = "list_tests.rs"]
mod tests;
