//! The fire list of a schedule (‹fires›): the runs that its fire times made
//! merged with its refused fires, newest fire time first.
//!
//! A fired run is a task run of a task target or a root workflow run of a
//! workflow target, of origin 2 with the schedule's `schedule_name_id`. Its
//! id is the fixed fire id of its fire time, a uuid v7 of the fire time, so a
//! fire time window is an id window: one page reads, in one `REPEATABLE READ`
//! snapshot, each run leaf of both families whose id range meets the window
//! (the partial index `fires (schedule_name_id, id) WHERE origin = 2` of each
//! leaf; a leaf that retention dropped after the leaf list was read is
//! skipped) and the refused fires by their primary key, each read with the
//! page size + 1 as its limit; it merges them in the list's order and cuts
//! the page.
//!
//! The list's order: the fire time descending; at one fire time a fired run
//! before a refused fire; then the run id descending; then a task run before
//! a workflow run with the same id (a schedule whose target changed from a
//! task to a workflow can hold both for one fire time). A cursor names the
//! last entry of its page, and the next page reads the entries after it in
//! that order. The list reads a removed schedule's fires too: no path deletes
//! a schedule's name row. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use super::{
    checkout_batch, col_unnamed, column, first_row, is_undefined_table,
    load_family_retention_classes_in_tx, query_in, query_unnamed_in, roll_back,
    validate_schedule_name, BrokerError, FiredRun, ScheduleError, StatementLog, Transaction,
    WorkDeadline, LOOKUP_SCHEDULE_NAME, RELEASE_SAVEPOINT_LEAF_PROBE,
    ROLLBACK_SAVEPOINT_LEAF_PROBE, SAVEPOINT_LEAF_PROBE, SCHEDULE_CHECKOUT_TAG,
    SCHEDULE_CURSOR_VERSION,
};
use crate::broker::contract_breach::ContractBreach;
use crate::history::ddl::classes::class_partition_name;
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::periods::boundary_uuid_from_millis;
use crate::history::reads::{validate_page_size, PageRequestError};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, SqlIdentifier, TypedStatement,
};
use perennial_core_model::catalog::{
    RunEndKind, TaskRunStateCode, WorkflowRunState, WorkflowRunStateCode,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::id_texts::{
    BinaryReader, PageCursorText, TextFormError, TextFormKind,
};
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;

/// The list tag of a fire list cursor's text form.
const SCHEDULE_FIRES_CURSOR_LIST_TAG: u8 = 3;

/// The entry byte of a cursor's text form: a fired task run, a refused fire,
/// a fired workflow run. Version 1 of the form wrote 0 and 1 only.
const CURSOR_ENTRY_TASK_RUN: u8 = 0;
const CURSOR_ENTRY_REFUSED: u8 = 1;
const CURSOR_ENTRY_WORKFLOW_RUN: u8 = 2;

/// The period leaves of a run family whose id ranges are open, newest first.
static LOAD_FIRE_PERIOD_LEAVES: TypedStatement = TypedStatement::new(
    "schedules_load_fire_period_leaves",
    "SELECT \
         p.retention_class_id, \
         perennial.perennial_uuid_time(p.lower_id) AS lower_at, \
         p.lower_id, \
         p.upper_id \
     FROM perennial.perennial_partition_ranges p \
     JOIN perennial.perennial_retention_classes rc ON rc.retention_class_id = p.retention_class_id \
     WHERE rc.family = $1 \
       AND rc.kind = 1 \
       AND p.state IN (1, 2, 5) \
     ORDER BY p.lower_id DESC, p.retention_class_id DESC",
    &[ParameterType::Int2],
);

static LIST_SCHEDULE_FIRE_REFUSALS: TypedStatement = TypedStatement::new(
    "schedules_list_fire_refusals",
    "SELECT fire_time, refused_at, skipped_before, refusal_cause \
     FROM perennial.perennial_schedule_fire_refusals \
     WHERE schedule_name_id = $1 \
       AND ($2::timestamptz IS NULL OR fire_time >= $2) \
       AND ($3::timestamptz IS NULL OR fire_time <= $3) \
       AND ($4::timestamptz IS NULL OR fire_time < $4) \
     ORDER BY fire_time DESC \
     LIMIT $5",
    &[
        ParameterType::Int4,
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Timestamptz,
        ParameterType::Int8,
    ],
);

/// Who fired the fire time of a listed run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireIssuer {
    /// The scheduler, at the fire time.
    Scheduler,
    /// A ‹fire_slot› command: its operator command row (kind 16).
    Command { command_id: Uuid },
}

/// Where a fired run stands at the list's read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FiredRunState<OpenStateCode> {
    /// Not ended: its state code (never the code of an ended run).
    Open { state_code: OpenStateCode },
    /// Ended: how, and when.
    Ended {
        end_kind: RunEndKind,
        ended_at: DateTime<Utc>,
    },
}

/// One entry of a schedule's fire list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleFireEntryKind {
    /// A task run that a fire of a task target sent.
    FiredTaskRun {
        task_run_id: Uuid,
        retention_class_id: i16,
        task_name_id: i32,
        task_name: String,
        fired_by: FireIssuer,
        skipped_before: i32,
        sent_at: DateTime<Utc>,
        state: FiredRunState<TaskRunStateCode>,
    },
    /// A root workflow run that a fire of a workflow target started.
    FiredWorkflowRun {
        workflow_run_id: Uuid,
        retention_class_id: i16,
        workflow_version_id: i32,
        workflow_name: String,
        version: i16,
        fired_by: FireIssuer,
        skipped_before: i32,
        started_at: DateTime<Utc>,
        state: FiredRunState<WorkflowRunStateCode>,
    },
    /// A fire time that made no run, with its refused-fire cause.
    Refused {
        cause: ScheduleRefusalCause,
        refused_at: DateTime<Utc>,
        skipped_before: i32,
    },
}

/// One entry in a schedule's merged fire history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFireEntry {
    pub fire_time: DateTime<Utc>,
    pub kind: ScheduleFireEntryKind,
}

/// The entry that a fire list cursor names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FireCursorEntry {
    FiredRun(FiredRun),
    Refused,
}

/// Keyset pagination cursor of [`list_fires`], encoded as `pc_...`: the last
/// entry of a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScheduleFiresCursor {
    pub fire_time: DateTime<Utc>,
    pub entry: FireCursorEntry,
}

/// Request for one page of a schedule's fire list (`size` in
/// `1..=PAGE_MAXIMUM`; `from` and `to` bound the fire time, both inclusive).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFiresPageRequest {
    pub schedule_name: String,
    pub size: usize,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub after: Option<ScheduleFiresCursor>,
}

/// One page of merged fired runs and refused fires returned by [`list_fires`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFiresPage {
    pub schedule_name_id: i32,
    pub entries: Vec<ScheduleFireEntry>,
    pub next_cursor: Option<ScheduleFiresCursor>,
    pub has_more: bool,
}

impl ScheduleFiresPageRequest {
    pub fn first(schedule_name: impl Into<String>, size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            schedule_name: schedule_name.into(),
            size,
            from: None,
            to: None,
            after: None,
        })
    }

    pub fn after(
        schedule_name: impl Into<String>,
        cursor: ScheduleFiresCursor,
        size: usize,
    ) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            schedule_name: schedule_name.into(),
            size,
            from: None,
            to: None,
            after: Some(cursor),
        })
    }

    pub fn with_window(mut self, from: Option<DateTime<Utc>>, to: Option<DateTime<Utc>>) -> Self {
        self.from = from;
        self.to = to;
        self
    }
}

impl ScheduleFiresCursor {
    /// The text form: version, list tag, the fire time (microseconds,
    /// big-endian), the entry byte and the run id (nil for a refused fire).
    pub fn to_text(self) -> Result<String, TextFormError> {
        let (entry, run_id) = match self.entry {
            FireCursorEntry::FiredRun(FiredRun::Task { task_run_id }) => {
                (CURSOR_ENTRY_TASK_RUN, task_run_id)
            }
            FireCursorEntry::FiredRun(FiredRun::Workflow { workflow_run_id }) => {
                (CURSOR_ENTRY_WORKFLOW_RUN, workflow_run_id)
            }
            FireCursorEntry::Refused => (CURSOR_ENTRY_REFUSED, Uuid::nil()),
        };
        let mut payload = Vec::with_capacity(2 + 8 + 1 + 16);
        payload.push(SCHEDULE_CURSOR_VERSION);
        payload.push(SCHEDULE_FIRES_CURSOR_LIST_TAG);
        payload.extend_from_slice(&self.fire_time.timestamp_micros().to_be_bytes());
        payload.push(entry);
        payload.extend_from_slice(run_id.as_bytes());
        PageCursorText(payload).to_text()
    }

    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(malformed("schedule fires cursor version must be >= 1").into());
        }
        if version > SCHEDULE_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        if reader.read_u8()? != SCHEDULE_FIRES_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let fire_time = reader.read_timestamp()?;
        let entry_byte = reader.read_u8()?;
        let run_id = reader.read_uuid()?;
        reader.finish()?;
        let entry = match (entry_byte, run_id.is_nil()) {
            (CURSOR_ENTRY_TASK_RUN, _) => FireCursorEntry::FiredRun(FiredRun::Task {
                task_run_id: run_id,
            }),
            (CURSOR_ENTRY_WORKFLOW_RUN, _) => FireCursorEntry::FiredRun(FiredRun::Workflow {
                workflow_run_id: run_id,
            }),
            (CURSOR_ENTRY_REFUSED, true) => FireCursorEntry::Refused,
            (CURSOR_ENTRY_REFUSED, false) => {
                return Err(malformed("a refused fire cursor names a run").into())
            }
            _ => return Err(malformed("invalid schedule fires cursor entry kind").into()),
        };
        Ok(Self { fire_time, entry })
    }

    /// The entry's place in the list's order: ascending keys are the list's
    /// order. Pure.
    fn order_key(&self) -> (Reverse<DateTime<Utc>>, EntryRank, Reverse<Uuid>, FamilyRank) {
        let time = Reverse(self.fire_time);
        match self.entry {
            FireCursorEntry::FiredRun(FiredRun::Task { task_run_id }) => (
                time,
                EntryRank::FiredRun,
                Reverse(task_run_id),
                FamilyRank::Task,
            ),
            FireCursorEntry::FiredRun(FiredRun::Workflow { workflow_run_id }) => (
                time,
                EntryRank::FiredRun,
                Reverse(workflow_run_id),
                FamilyRank::Workflow,
            ),
            FireCursorEntry::Refused => (
                time,
                EntryRank::RefusedFire,
                Reverse(Uuid::nil()),
                FamilyRank::Task,
            ),
        }
    }
}

fn malformed(reason: &'static str) -> TextFormError {
    TextFormError::Malformed {
        expected: TextFormKind::PageCursor,
        reason,
    }
}

/// At one fire time, a fired run comes before a refused fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EntryRank {
    FiredRun,
    RefusedFire,
}

/// With one run id, a task run comes before a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FamilyRank {
    Task,
    Workflow,
}

impl ScheduleFireEntry {
    /// The cursor that names this entry. Pure.
    fn cursor(&self) -> ScheduleFiresCursor {
        let entry = match &self.kind {
            ScheduleFireEntryKind::FiredTaskRun { task_run_id, .. } => {
                FireCursorEntry::FiredRun(FiredRun::Task {
                    task_run_id: *task_run_id,
                })
            }
            ScheduleFireEntryKind::FiredWorkflowRun {
                workflow_run_id, ..
            } => FireCursorEntry::FiredRun(FiredRun::Workflow {
                workflow_run_id: *workflow_run_id,
            }),
            ScheduleFireEntryKind::Refused { .. } => FireCursorEntry::Refused,
        };
        ScheduleFiresCursor {
            fire_time: self.fire_time,
            entry,
        }
    }
}

/// The fired runs and refused fires that one page reads: the entries after
/// the cursor in the list's order, inside the request's fire time window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PageWindow {
    /// The lowest fire id of the window.
    from_id: Option<Uuid>,
    /// Fired task runs: ids below this bound.
    task_before: Option<Uuid>,
    /// Fired workflow runs: ids below this bound.
    workflow_before: Option<Uuid>,
    refusals: RefusalWindow,
}

/// The fire times of the refused fires that one page reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RefusalWindow {
    from: Option<DateTime<Utc>>,
    to_inclusive: Option<DateTime<Utc>>,
    before: Option<DateTime<Utc>>,
}

impl PageWindow {
    /// The window of `request`. Pure.
    fn of(request: &ScheduleFiresPageRequest) -> Self {
        let from = request.from.map(round_up_to_millisecond);
        let from_id = from.map(first_fire_id_at);
        let to_bound = request.to.map(first_fire_id_after);
        let mut window = Self {
            from_id,
            task_before: to_bound,
            workflow_before: to_bound,
            refusals: RefusalWindow {
                from,
                to_inclusive: request.to,
                before: None,
            },
        };
        let Some(after) = request.after else {
            return window;
        };
        match after.entry {
            FireCursorEntry::FiredRun(FiredRun::Task { task_run_id }) => {
                window.task_before = lowest(to_bound, Some(task_run_id));
                window.workflow_before = lowest(to_bound, id_bound_including(task_run_id));
                window.refusals.to_inclusive = lowest(request.to, Some(after.fire_time));
            }
            FireCursorEntry::FiredRun(FiredRun::Workflow { workflow_run_id }) => {
                window.task_before = lowest(to_bound, Some(workflow_run_id));
                window.workflow_before = window.task_before;
                window.refusals.to_inclusive = lowest(request.to, Some(after.fire_time));
            }
            FireCursorEntry::Refused => {
                window.task_before = lowest(to_bound, Some(first_fire_id_at(after.fire_time)));
                window.workflow_before = window.task_before;
                window.refusals.before = Some(after.fire_time);
            }
        }
        window
    }

    /// The upper id bound of `family`'s fired runs. Pure.
    const fn before(&self, family: RetentionFamily) -> Option<Uuid> {
        match family {
            RetentionFamily::Task => self.task_before,
            RetentionFamily::Workflow => self.workflow_before,
        }
    }
}

/// The higher of two optional lower bounds (`None`: no bound). Pure.
fn highest<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(bound), None) | (None, Some(bound)) => Some(bound),
        (None, None) => None,
    }
}

/// The lower of two optional upper bounds (`None`: no bound). Pure.
fn lowest<T: Ord>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(bound), None) | (None, Some(bound)) => Some(bound),
        (None, None) => None,
    }
}

/// The exclusive upper id bound that includes `id`: the next id in uuid
/// order; `None` (no bound) after the highest id. Pure.
fn id_bound_including(id: Uuid) -> Option<Uuid> {
    id.as_u128().checked_add(1).map(Uuid::from_u128)
}

/// `at` rounded up to a whole millisecond. A fired run carries its fire time
/// in whole milliseconds of its id, so the lower bound of a window is a whole
/// millisecond for fired runs and refused fires alike. Pure.
pub(super) fn round_up_to_millisecond(at: DateTime<Utc>) -> DateTime<Utc> {
    let past_millisecond = i64::from(at.timestamp_subsec_nanos() % 1_000_000);
    match past_millisecond {
        0 => at,
        past => at + chrono::Duration::nanoseconds(1_000_000 - past),
    }
}

/// The lowest fire id of the millisecond of `at`; a time before 1970 maps to
/// the lowest id. Pure.
fn first_fire_id_at(at: DateTime<Utc>) -> Uuid {
    boundary_uuid_from_millis(u64::try_from(at.timestamp_millis()).unwrap_or(0))
}

/// The lowest fire id after the millisecond of `at`. Pure.
fn first_fire_id_after(at: DateTime<Utc>) -> Uuid {
    let millis = u64::try_from(at.timestamp_millis()).unwrap_or(0);
    boundary_uuid_from_millis(millis.saturating_add(1))
}

/// Keyset-paginated listing of a schedule's fired runs merged with its
/// refused fires (see the module documentation). Works for live and removed
/// schedules. Errors: an invalid name or page size, a name that no schedule
/// ever had, a failed statement.
pub(crate) async fn list_fires(
    pool: &CorePool,
    log: StatementLog,
    request: &ScheduleFiresPageRequest,
) -> Result<ScheduleFiresPage, ScheduleError> {
    validate_schedule_name(&request.schedule_name)?;
    validate_page_size(request.size)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCHEDULE_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let read = list_fires_in_tx(&mut tx, log, request, deadline).await;
    let rolled_back = roll_back(tx, deadline).await;
    match (read, rolled_back) {
        (Err(read_error), _) => Err(read_error),
        (Ok(page), Ok(())) => Ok(page),
        (Ok(_), Err(rollback_error)) => Err(rollback_error.into()),
    }
}

async fn list_fires_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    request: &ScheduleFiresPageRequest,
    deadline: WorkDeadline,
) -> Result<ScheduleFiresPage, ScheduleError> {
    let name_rows = query_in(
        tx,
        log,
        &LOOKUP_SCHEDULE_NAME
            .bind()
            .value(&request.schedule_name)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(name_row) = first_row(name_rows) else {
        return Err(ScheduleError::ScheduleNotRegistered {
            name: request.schedule_name.clone(),
        });
    };
    let schedule_name_id: i32 =
        column(&name_row, &LOOKUP_SCHEDULE_NAME, "schedule_name_id").map_err(BrokerError::from)?;
    let read = PageRead {
        schedule_name_id,
        window: PageWindow::of(request),
        row_limit: row_limit(request.size),
    };
    let window_is_empty = matches!((request.from, request.to), (Some(from), Some(to)) if from > to);
    let mut merged = Vec::new();
    if !window_is_empty {
        for family in [RetentionFamily::Task, RetentionFamily::Workflow] {
            merged.extend(fired_runs_in(tx, log, family, &read, deadline).await?);
        }
        merged.extend(refused_fires_in(tx, log, &read, deadline).await?);
    }
    Ok(page_of(schedule_name_id, merged, request.size))
}

/// The facts that each statement of one page reads with.
struct PageRead {
    schedule_name_id: i32,
    window: PageWindow,
    /// The page size + 1: each statement's limit.
    row_limit: i64,
}

/// The limit of each statement of a page of `size` entries (validated to
/// `1..=PAGE_MAXIMUM`). Pure.
fn row_limit(size: usize) -> i64 {
    let size = i64::try_from(size)
        .unwrap_or_else(|_| panic!("a fire list page size {size} that its validation let pass"));
    size + 1
}

/// The page of `merged` entries: sorted in the list's order and cut to
/// `size`, with the cursor of its last entry when more follow. Pure.
fn page_of(
    schedule_name_id: i32,
    mut merged: Vec<ScheduleFireEntry>,
    size: usize,
) -> ScheduleFiresPage {
    merged.sort_by_key(|entry| entry.cursor().order_key());
    let has_more = merged.len() > size;
    merged.truncate(size);
    let next_cursor = match has_more {
        true => merged.last().map(ScheduleFireEntry::cursor),
        false => None,
    };
    ScheduleFiresPage {
        schedule_name_id,
        entries: merged,
        next_cursor,
        has_more,
    }
}

/// The span of one run leaf: a period of a period class, or the one leaf of
/// a class kept forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeafSpan {
    Period {
        lower_date: NaiveDate,
        upper_id: Uuid,
    },
    Forever,
}

/// Orders `Forever` leaves first (no upper id bound), then `Period` leaves by
/// descending `upper_id` (and descending `lower_date` on ties) so once `size + 1`
/// newer runs are found, every remaining period leaf with `upper_id <= cutoff`
/// can be skipped. Pure.
fn compare_leaf_span(left: LeafSpan, right: LeafSpan) -> std::cmp::Ordering {
    match (left, right) {
        (
            LeafSpan::Period {
                upper_id: left_upper,
                lower_date: left_lower,
            },
            LeafSpan::Period {
                upper_id: right_upper,
                lower_date: right_lower,
            },
        ) => right_upper
            .cmp(&left_upper)
            .then_with(|| right_lower.cmp(&left_lower)),
        (LeafSpan::Forever, LeafSpan::Forever) => std::cmp::Ordering::Equal,
        (LeafSpan::Forever, LeafSpan::Period { .. }) => std::cmp::Ordering::Less,
        (LeafSpan::Period { .. }, LeafSpan::Forever) => std::cmp::Ordering::Greater,
    }
}

/// Tracks the `limit`-th highest run id seen in one family so period leaves
/// whose exclusive `upper_id` is at or below that cutoff can be skipped.
struct TopIdCutoff {
    limit: usize,
    ids: BinaryHeap<Reverse<Uuid>>,
}

impl TopIdCutoff {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            ids: BinaryHeap::with_capacity(limit),
        }
    }

    fn record(&mut self, id: Uuid) {
        if self.limit == 0 {
            return;
        }
        if self.ids.len() < self.limit {
            self.ids.push(Reverse(id));
        } else if let Some(&Reverse(min_id)) = self.ids.peek() {
            if id > min_id {
                let _ = self.ids.pop();
                self.ids.push(Reverse(id));
            }
        }
    }

    fn cutoff_id(&self) -> Option<Uuid> {
        (self.ids.len() >= self.limit)
            .then(|| self.ids.peek().map(|Reverse(id)| *id))
            .flatten()
    }

    fn period_leaf_is_below_cutoff(&self, span: LeafSpan) -> bool {
        match span {
            LeafSpan::Period { upper_id, .. } => {
                self.cutoff_id().is_some_and(|cutoff| upper_id <= cutoff)
            }
            LeafSpan::Forever => false,
        }
    }
}

fn entry_run_id(entry: &ScheduleFireEntry) -> Option<Uuid> {
    match &entry.kind {
        ScheduleFireEntryKind::FiredTaskRun { task_run_id, .. } => Some(*task_run_id),
        ScheduleFireEntryKind::FiredWorkflowRun {
            workflow_run_id, ..
        } => Some(*workflow_run_id),
        ScheduleFireEntryKind::Refused { .. } => None,
    }
}

/// One run leaf of a family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RunLeaf {
    class_id: i16,
    span: LeafSpan,
}

impl RunLeaf {
    /// The leaf of `table` (`perennial_task_runs`, `perennial_task_run_ends` or
    /// `perennial_workflow_runs`) for this class and span. Pure.
    ///
    /// Errors: the class id makes no leaf name.
    fn name(&self, table: &str) -> Result<SqlIdentifier, ContractBreach> {
        match self.span {
            LeafSpan::Period { lower_date, .. } => {
                period_leaf_name(table, self.class_id, lower_date)
            }
            LeafSpan::Forever => class_partition_name(table, self.class_id),
        }
    }
}

/// The run leaves of `family` that the page's id window meets: the leaf of
/// each class kept forever, then the open period leaves ordered by descending
/// `upper_id`.
async fn run_leaves_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    window: &PageWindow,
    deadline: WorkDeadline,
) -> Result<Vec<RunLeaf>, ScheduleError> {
    let family_code = family.as_i16();
    let statement = LOAD_FIRE_PERIOD_LEAVES.bind().value(&family_code).finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let before = window.before(family);
    let mut leaves = Vec::with_capacity(rows.len());
    for row in &rows {
        let lower_id: Uuid = get(row, &LOAD_FIRE_PERIOD_LEAVES, "lower_id")?;
        let upper_id: Uuid = get(row, &LOAD_FIRE_PERIOD_LEAVES, "upper_id")?;
        let below_window = window.from_id.is_some_and(|from| upper_id <= from);
        let above_window = before.is_some_and(|bound| lower_id >= bound);
        if below_window || above_window {
            continue;
        }
        let lower_at: DateTime<Utc> = get(row, &LOAD_FIRE_PERIOD_LEAVES, "lower_at")?;
        leaves.push(RunLeaf {
            class_id: get(row, &LOAD_FIRE_PERIOD_LEAVES, "retention_class_id")?,
            span: LeafSpan::Period {
                lower_date: lower_at.date_naive(),
                upper_id,
            },
        });
    }
    let classes = load_family_retention_classes_in_tx(tx, log, family, deadline).await?;
    for (class_id, meta) in classes {
        match meta {
            RetentionClassMeta::Forever => leaves.push(RunLeaf {
                class_id,
                span: LeafSpan::Forever,
            }),
            RetentionClassMeta::Period { .. } => {}
        }
    }
    leaves.sort_by(|a, b| compare_leaf_span(a.span, b.span));
    Ok(leaves)
}

/// The fired runs of `family` inside the page's window, stopping once `size + 1`
/// newer runs make all remaining older period leaves unreachable.
async fn fired_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    read: &PageRead,
    deadline: WorkDeadline,
) -> Result<Vec<ScheduleFireEntry>, ScheduleError> {
    let before = read.window.before(family);
    let empty = matches!((read.window.from_id, before), (Some(from), Some(bound)) if from >= bound);
    if empty {
        return Ok(Vec::new());
    }
    let leaves = run_leaves_in(tx, log, family, &read.window, deadline).await?;
    let limit = usize::try_from(read.row_limit)
        .unwrap_or_else(|_| panic!("fire list row limit {} must fit usize", read.row_limit));
    let mut cutoff = TopIdCutoff::new(limit);
    let mut entries = Vec::new();
    for leaf in leaves {
        if cutoff.period_leaf_is_below_cutoff(leaf.span) {
            break;
        }
        let (statement, sql) = match family {
            RetentionFamily::Task => ("schedules_list_fires_task_leaf", task_leaf_sql(&leaf)?),
            RetentionFamily::Workflow => (
                "schedules_list_fires_workflow_leaf",
                workflow_leaf_sql(&leaf)?,
            ),
        };
        let leaf_read = LeafRead {
            statement,
            sql: &sql,
            class_id: leaf.class_id,
            from_id: highest(read.window.from_id, cutoff.cutoff_id()),
            before,
        };
        let Some(rows) = read_leaf_rows_in(tx, log, read, &leaf_read, deadline).await? else {
            continue;
        };
        for row in &rows {
            let entry = match family {
                RetentionFamily::Task => task_entry(row, statement)?,
                RetentionFamily::Workflow => workflow_entry(row, statement)?,
            };
            if let Some(run_id) = entry_run_id(&entry) {
                cutoff.record(run_id);
            }
            entries.push(entry);
        }
    }
    Ok(entries)
}

/// The fired task runs of one leaf: the run, its task name, its live attempt
/// state and its end. Pure.
///
/// Errors: as [`RunLeaf::name`].
fn task_leaf_sql(leaf: &RunLeaf) -> Result<String, ContractBreach> {
    Ok(format!(
        "SELECT t.id, t.retention_class_id, t.task_name_id, tn.name AS task_name, t.fired_by, \
                t.fire_command_id, t.skipped_before, t.sent_at, \
                perennial.perennial_uuid_time(t.id) AS fire_time, q.state AS live_state, \
                e.outcome AS end_outcome, e.ended_at AS ended_at \
         FROM perennial.{runs} t \
         JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
         LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
         LEFT JOIN perennial.{ends} e \
           ON e.task_run_id = t.id AND e.retention_class_id = t.retention_class_id \
         WHERE t.origin = 2 AND t.schedule_name_id = $1 AND t.retention_class_id = $2 \
           AND ($3::uuid IS NULL OR t.id >= $3) AND ($4::uuid IS NULL OR t.id < $4) \
         ORDER BY t.id DESC \
         LIMIT $5",
        runs = leaf.name("perennial_task_runs")?,
        ends = leaf.name("perennial_task_run_ends")?,
    ))
}

/// The fired root workflow runs of one leaf: the run, its workflow version
/// and its state. Pure.
///
/// Errors: as [`RunLeaf::name`].
fn workflow_leaf_sql(leaf: &RunLeaf) -> Result<String, ContractBreach> {
    Ok(format!(
        "SELECT r.id, r.retention_class_id, r.workflow_version_id, wf.name AS workflow_name, \
                wv.version, r.fired_by, r.fire_command_id, r.skipped_before, r.started_at, \
                perennial.perennial_uuid_time(r.id) AS fire_time, r.state, r.ended_at \
         FROM perennial.{runs} r \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE r.origin = 2 AND r.schedule_name_id = $1 AND r.retention_class_id = $2 \
           AND ($3::uuid IS NULL OR r.id >= $3) AND ($4::uuid IS NULL OR r.id < $4) \
         ORDER BY r.id DESC \
         LIMIT $5",
        runs = leaf.name("perennial_workflow_runs")?,
    ))
}

/// One leaf statement of a page.
struct LeafRead<'a> {
    statement: &'static str,
    sql: &'a str,
    class_id: i16,
    /// The effective lower id bound for this leaf (tightened by the cutoff id).
    from_id: Option<Uuid>,
    /// The upper id bound of the leaf's family.
    before: Option<Uuid>,
}

/// The rows of one leaf statement, read under a savepoint; `None` when the
/// leaf does not exist (retention dropped it after the leaf list was read).
async fn read_leaf_rows_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: &PageRead,
    leaf: &LeafRead<'_>,
    deadline: WorkDeadline,
) -> Result<Option<Vec<Row>>, ScheduleError> {
    log.log_script(&SAVEPOINT_LEAF_PROBE);
    tx.run_script(&SAVEPOINT_LEAF_PROBE, deadline)
        .await
        .map_err(BrokerError::from)?;
    let rows = query_unnamed_in(
        tx,
        log,
        leaf.statement,
        leaf.sql,
        &[
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Int8,
        ],
        &[
            &read.schedule_name_id,
            &leaf.class_id,
            &leaf.from_id,
            &leaf.before,
            &read.row_limit,
        ],
        deadline,
    )
    .await;
    let found = match rows {
        Ok(rows) => Some(rows),
        Err(failure) if is_undefined_table(&failure) => {
            log.log_script(&ROLLBACK_SAVEPOINT_LEAF_PROBE);
            tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            None
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };
    log.log_script(&RELEASE_SAVEPOINT_LEAF_PROBE);
    tx.run_script(&RELEASE_SAVEPOINT_LEAF_PROBE, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(found)
}

/// Who fired the run `run`, from its stored pair. Pure.
///
/// Errors: a pair outside the CHECK `fire_by_origin` of the run table.
fn fire_issuer(
    run: Uuid,
    fired_by: i16,
    fire_command_id: Option<Uuid>,
) -> Result<FireIssuer, ContractBreach> {
    match (
        super::ScheduleFiredBy::from_db_code(fired_by),
        fire_command_id,
    ) {
        (Some(super::ScheduleFiredBy::Scheduler), None) => Ok(FireIssuer::Scheduler),
        (Some(super::ScheduleFiredBy::FireSlotCommand), Some(command_id)) => {
            Ok(FireIssuer::Command { command_id })
        }
        (found, command) => Err(ContractBreach::impossible(
            format!("fired run {run}"),
            format!("it has fired_by {fired_by} ({found:?}) with the fire command {command:?}"),
        )),
    }
}

/// The entry of one row of a task leaf statement.
fn task_entry(row: &Row, statement: &'static str) -> Result<ScheduleFireEntry, ScheduleError> {
    let task_run_id: Uuid = col_unnamed(row, statement, "id")?;
    let fired_by: i16 = col_unnamed(row, statement, "fired_by")?;
    let state = fired_task_run_state(
        task_run_id,
        col_unnamed(row, statement, "live_state")?,
        col_unnamed(row, statement, "end_outcome")?,
        col_unnamed(row, statement, "ended_at")?,
    )?;
    Ok(ScheduleFireEntry {
        fire_time: col_unnamed(row, statement, "fire_time")?,
        kind: ScheduleFireEntryKind::FiredTaskRun {
            task_run_id,
            retention_class_id: col_unnamed(row, statement, "retention_class_id")?,
            task_name_id: col_unnamed(row, statement, "task_name_id")?,
            task_name: col_unnamed(row, statement, "task_name")?,
            fired_by: fire_issuer(
                task_run_id,
                fired_by,
                col_unnamed(row, statement, "fire_command_id")?,
            )?,
            skipped_before: col_unnamed(row, statement, "skipped_before")?,
            sent_at: col_unnamed(row, statement, "sent_at")?,
            state,
        },
    })
}

/// The state of a fired task run: ended by its end row; otherwise by its
/// attempt queue entry, waiting when it has none. Pure.
///
/// Errors: a code or a pair outside the CHECKs of the queue and end rows.
fn fired_task_run_state(
    task_run: Uuid,
    live_state: Option<i16>,
    end_outcome: Option<i16>,
    ended_at: Option<DateTime<Utc>>,
) -> Result<FiredRunState<TaskRunStateCode>, ContractBreach> {
    match (end_outcome, ended_at) {
        (Some(outcome), Some(ended_at)) => {
            let end_kind = RunEndKind::from_db_code(outcome).ok_or_else(|| {
                ContractBreach::outside_its_set(
                    format!("task run {task_run}"),
                    "end outcome",
                    outcome,
                )
            })?;
            return Ok(FiredRunState::Ended { end_kind, ended_at });
        }
        (None, None) => {}
        (outcome, at) => {
            return Err(ContractBreach::impossible(
                format!("task run {task_run}"),
                format!("it has the end outcome {outcome:?} with the end time {at:?}"),
            ));
        }
    }
    let Some(code) = live_state else {
        return Ok(FiredRunState::Open {
            state_code: TaskRunStateCode::Waiting,
        });
    };
    let state_code = match AttemptQueueState::from_db_code(code) {
        Some(
            AttemptQueueState::Waiting
            | AttemptQueueState::WaitsForLimitPlace
            | AttemptQueueState::ArrivesWhenDue,
        ) => TaskRunStateCode::Waiting,
        Some(AttemptQueueState::Claimed) => TaskRunStateCode::Claimed,
        Some(AttemptQueueState::Begun) => TaskRunStateCode::Running,
        Some(AttemptQueueState::Parked) => TaskRunStateCode::WaitsForWorkflowRun,
        Some(AttemptQueueState::StopRequested) => TaskRunStateCode::Cancelling,
        None => {
            return Err(ContractBreach::outside_its_set(
                format!("task run {task_run}"),
                "attempt state",
                code,
            ));
        }
    };
    Ok(FiredRunState::Open { state_code })
}

/// The entry of one row of a workflow leaf statement.
fn workflow_entry(row: &Row, statement: &'static str) -> Result<ScheduleFireEntry, ScheduleError> {
    let workflow_run_id: Uuid = col_unnamed(row, statement, "id")?;
    let fired_by: i16 = col_unnamed(row, statement, "fired_by")?;
    let state = fired_workflow_run_state(
        workflow_run_id,
        col_unnamed(row, statement, "state")?,
        col_unnamed(row, statement, "ended_at")?,
    )?;
    Ok(ScheduleFireEntry {
        fire_time: col_unnamed(row, statement, "fire_time")?,
        kind: ScheduleFireEntryKind::FiredWorkflowRun {
            workflow_run_id,
            retention_class_id: col_unnamed(row, statement, "retention_class_id")?,
            workflow_version_id: col_unnamed(row, statement, "workflow_version_id")?,
            workflow_name: col_unnamed(row, statement, "workflow_name")?,
            version: col_unnamed(row, statement, "version")?,
            fired_by: fire_issuer(
                workflow_run_id,
                fired_by,
                col_unnamed(row, statement, "fire_command_id")?,
            )?,
            skipped_before: col_unnamed(row, statement, "skipped_before")?,
            started_at: col_unnamed(row, statement, "started_at")?,
            state,
        },
    })
}

/// The state of a fired workflow run from its stored state and end time. Pure.
///
/// Errors: a code or a pair outside the CHECKs of the run table.
fn fired_workflow_run_state(
    run: Uuid,
    stored: i16,
    ended_at: Option<DateTime<Utc>>,
) -> Result<FiredRunState<WorkflowRunStateCode>, ContractBreach> {
    let state = WorkflowRunState::from_db_code(stored).ok_or_else(|| {
        ContractBreach::outside_its_set(format!("workflow run {run}"), "state", stored)
    })?;
    match (state.end_kind(), ended_at) {
        (Some(end_kind), Some(ended_at)) => Ok(FiredRunState::Ended { end_kind, ended_at }),
        (None, None) => Ok(FiredRunState::Open {
            state_code: state.state_code(),
        }),
        (end, at) => Err(ContractBreach::impossible(
            format!("workflow run {run}"),
            format!("it is in the state {stored} (end {end:?}) with the end time {at:?}"),
        )),
    }
}

/// The refused fires inside the page's window, at most the row limit.
async fn refused_fires_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: &PageRead,
    deadline: WorkDeadline,
) -> Result<Vec<ScheduleFireEntry>, ScheduleError> {
    let refusals = read.window.refusals;
    let statement = LIST_SCHEDULE_FIRE_REFUSALS
        .bind()
        .value(&read.schedule_name_id)
        .value(&refusals.from)
        .value(&refusals.to_inclusive)
        .value(&refusals.before)
        .value(&read.row_limit)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let mut entries = Vec::with_capacity(rows.len());
    for row in &rows {
        let fire_time: DateTime<Utc> = get(row, &LIST_SCHEDULE_FIRE_REFUSALS, "fire_time")?;
        let cause_code: i16 = get(row, &LIST_SCHEDULE_FIRE_REFUSALS, "refusal_cause")?;
        let cause = ScheduleRefusalCause::from_db_code(cause_code).ok_or_else(|| {
            let fire = format!(
                "the refused fire of schedule {} at {fire_time}",
                read.schedule_name_id
            );
            ContractBreach::outside_its_set(fire, "refusal cause", cause_code)
        })?;
        entries.push(ScheduleFireEntry {
            fire_time,
            kind: ScheduleFireEntryKind::Refused {
                cause,
                refused_at: get(row, &LIST_SCHEDULE_FIRE_REFUSALS, "refused_at")?,
                skipped_before: get(row, &LIST_SCHEDULE_FIRE_REFUSALS, "skipped_before")?,
            },
        });
    }
    Ok(entries)
}

/// One column of a row of a typed statement.
fn get<'row, T: perennial_core_db::db::FromSql<'row>>(
    row: &'row Row,
    statement: &TypedStatement,
    name: &'static str,
) -> Result<T, ScheduleError> {
    column(row, statement, name).map_err(|cause| BrokerError::from(cause).into())
}

#[cfg(test)]
mod pure_tests;
