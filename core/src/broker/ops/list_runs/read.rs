//! The page read of the run list: the parameters of each list's statement,
//! the decoding of its rows and the cursor of the next page.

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

use super::filter::{
    ChildRuns, NotCompletedEnd, OpenTaskState, OpenWorkflowState, RunFilter, RunListCursor,
    RunListRequest, RunSubject, RunsBefore, TaskRunScope, TaskTarget, Wanted, WorkflowRunScope,
    WorkflowTarget,
};
use super::statements::{
    CHILDREN_OF, ENDED_TASK_RUNS, ENDED_WORKFLOW_RUNS, HELD_TASK_RUNS, LIVE_TASK_RUNS,
    NOT_COMPLETED_WORKFLOW_RUNS, OPEN_RUNS_OF_WORKFLOWS, OPEN_TASK_RUNS, OPEN_WORKFLOW_RUNS,
    STEPS_OF, STOPPED_WORKFLOW_RUNS, TASK_RERUNS, TASK_RUNS, WORKFLOW_RERUNS, WORKFLOW_RUNS,
};
use super::summary::{decode_summary, RunForm, RunState, RunSummary};
use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::repeat::FeedPositionText;
use crate::catalog::{
    QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunState, WorkflowRunStateCode,
};
use crate::core::defaults::LIVE_SCAN_MAXIMUM;
use crate::core::history::periods::boundary_uuid_from_time;
use crate::core::history::reads::pages::PageRequestError;
use crate::core::lifecycle::AttemptQueueState;
use crate::db::{BoundStatement, CorePool, Row, TypedStatement};
use crate::workflow_engine::quarantine::list::{
    list_quarantined_runs, QuarantinedBefore, QuarantinedRunListRequest, ReasonFilter,
    VersionFilter,
};

/// Whether a page reached the bound of the live scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunPageScan {
    /// The page read what its list reads.
    Complete,
    /// The live scan read [`LIVE_SCAN_MAXIMUM`] open entries before it found
    /// a full page. The page may be short or empty; when `next_after` is
    /// set, the next page continues after the last scanned entry.
    ScanLimitReached,
}

/// One page of a list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPage {
    pub items: Vec<RunSummary>,
    /// The cursor of the next page; `None` after the last page.
    pub next_after: Option<RunListCursor>,
    /// The feed position of the snapshot that read the page.
    pub position: FeedPositionText,
    pub scan: RunPageScan,
}

/// Why a page cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum ListRunsError {
    #[error(transparent)]
    Page(#[from] PageRequestError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// The decoded rows of one statement.
struct PageRows {
    position: i64,
    rows: Vec<KeyedSummary>,
    /// The first raw row, for the columns that only some lists carry.
    first: Row,
}

struct KeyedSummary {
    summary: RunSummary,
    key_xact: Option<i64>,
    key_seq: Option<i32>,
}

/// Reads one page of the list that `request` names.
///
/// Errors: [`ListRunsError`]: a cursor of another list, or a failed or
/// undecodable statement. Writes nothing.
pub async fn list_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
) -> Result<RunPage, ListRunsError> {
    match &request.filter {
        RunFilter::OpenTaskRuns {
            target,
            states,
            before,
        } => open_task_runs(pool, log, request, target, states, *before).await,
        RunFilter::EndedTaskRuns {
            target,
            ends,
            before,
        } => ended_task_runs(pool, log, request, target, ends, *before).await,
        RunFilter::EndedWorkflowRuns {
            target,
            ends,
            children,
            before,
        } => {
            let wanted = EndedWorkflows {
                ends,
                children: *children,
                before: *before,
            };
            ended_workflow_runs(pool, log, request, target, wanted).await
        }
        RunFilter::OpenWorkflowRuns {
            target,
            states,
            before,
        } => open_workflow_runs(pool, log, request, target, states, *before).await,
        RunFilter::TaskRuns {
            target,
            scope,
            before,
        } => task_runs(pool, log, request, target, *scope, *before).await,
        RunFilter::WorkflowRuns {
            target,
            scope,
            before,
        } => workflow_runs(pool, log, request, target, *scope, *before).await,
        RunFilter::NotCompletedWorkflowRuns {
            target,
            end,
            before,
        } => not_completed_workflows(pool, log, request, target, *end, *before).await,
        RunFilter::Quarantined {
            target,
            reasons,
            before,
        } => quarantined(pool, log, request, target, reasons, *before).await,
        RunFilter::LiveTaskRuns { target, before } => {
            live_task_runs(pool, log, request, target, *before).await
        }
        RunFilter::ChildrenOf { parent } => {
            by_step(pool, log, request, &CHILDREN_OF, *parent).await
        }
        RunFilter::StepsOf { run } => by_step(pool, log, request, &STEPS_OF, *run).await,
        RunFilter::RerunsOf { source } => reruns(pool, log, request, *source).await,
    }
}

fn mismatch() -> ListRunsError {
    ListRunsError::Page(PageRequestError::CursorOfAnotherList)
}

/// The rows fetched for a page: one more than its size.
fn fetch_rows(request: &RunListRequest) -> i64 {
    i64::try_from(request.size() + 1)
        .unwrap_or_else(|_| panic!("page size {} passes i64", request.size()))
}

fn name_of_task(target: &TaskTarget) -> Option<String> {
    match target {
        TaskTarget::EveryTask => None,
        TaskTarget::Task { name } => Some(name.clone()),
    }
}

/// The name and version that a workflow target names.
fn name_of_workflow(target: &WorkflowTarget) -> (Option<String>, Option<i16>) {
    match target {
        WorkflowTarget::EveryWorkflow => (None, None),
        WorkflowTarget::AllVersions { name } => (Some(name.clone()), None),
        WorkflowTarget::OneVersion { name, version } => (Some(name.clone()), Some(*version)),
    }
}

fn before_of(before: RunsBefore) -> Option<DateTime<Utc>> {
    match before {
        RunsBefore::NoBound => None,
        RunsBefore::Before(at) => Some(at),
    }
}

/// A place in a list that is ordered by the run id and the retention class,
/// newest first. A page holds the runs below its place.
type RunPlace = (Uuid, i16);

const ABOVE_EVERY_RUN: RunPlace = (Uuid::max(), i16::MAX);
const BELOW_EVERY_RUN: RunPlace = (Uuid::nil(), i16::MIN);

/// The place below which each run has an id time before `before`. Pure.
fn place_before(before: RunsBefore) -> RunPlace {
    match before {
        RunsBefore::NoBound => ABOVE_EVERY_RUN,
        RunsBefore::Before(at) => (boundary_uuid_from_time(at), i16::MIN),
    }
}

/// Runs `bound` of `statement` and decodes its rows.
async fn fetch(
    pool: &CorePool,
    log: StatementLog,
    statement: &'static TypedStatement,
    bound: BoundStatement<'_>,
) -> Result<PageRows, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let first = rows.first().ok_or(RowDecodeError::Shape {
        statement: statement.name(),
        reason: "no feed counter row: the feed was never seeded".to_owned(),
    })?;
    let position: i64 = column(first, statement, "feed_position")?;
    let mut decoded = Vec::new();
    for row in &rows {
        if let Some(summary) = decode_summary(statement, row)? {
            decoded.push(KeyedSummary {
                summary,
                key_xact: column(row, statement, "key_xact")?,
                key_seq: column(row, statement, "key_seq")?,
            });
        }
    }
    let first = rows.into_iter().next().ok_or(RowDecodeError::NoRow {
        statement: statement.name(),
    })?;
    Ok(PageRows {
        position,
        rows: decoded,
        first,
    })
}

/// Splits `rows` into the page and the flag of a further page.
fn split_page(rows: Vec<KeyedSummary>, size: usize) -> (Vec<KeyedSummary>, bool) {
    let more = rows.len() > size;
    let page = rows.into_iter().take(size).collect();
    (page, more)
}

fn finish_page(
    position: i64,
    page: Vec<KeyedSummary>,
    next_after: Option<RunListCursor>,
    scan: RunPageScan,
) -> RunPage {
    RunPage {
        items: page.into_iter().map(|keyed| keyed.summary).collect(),
        next_after,
        position: FeedPositionText::end_of_group(position),
        scan,
    }
}

/// The cursor after the last row of `page`, by `after`, when `more` rows
/// follow.
fn next_cursor(
    page: &[KeyedSummary],
    more: bool,
    after: fn(&KeyedSummary) -> RunListCursor,
) -> Option<RunListCursor> {
    match (more, page.last()) {
        (true, Some(last)) => Some(after(last)),
        (true, None) | (false, _) => None,
    }
}

fn subject_id(keyed: &KeyedSummary) -> Uuid {
    match keyed.summary.subject {
        RunSubject::TaskRun(id) | RunSubject::WorkflowRun(id) => id,
    }
}

fn after_id(keyed: &KeyedSummary) -> RunListCursor {
    RunListCursor::RunId {
        run_id: subject_id(keyed),
        class: keyed.summary.retention_class_id,
    }
}

fn after_task_run(keyed: &KeyedSummary) -> RunListCursor {
    let run_id = subject_id(keyed);
    let class = keyed.summary.retention_class_id;
    match (keyed.summary.end, keyed.key_xact) {
        (Some(_), Some(end_position)) => RunListCursor::EndedRun {
            end_position,
            run_id,
            class,
        },
        (Some(_), None) | (None, _) => RunListCursor::OpenTask { run_id, class },
    }
}

fn after_end(keyed: &KeyedSummary) -> RunListCursor {
    RunListCursor::EndedRun {
        end_position: keyed.key_xact.unwrap_or_else(|| {
            panic!(
                "run {} of a not-completed list has no end position",
                subject_id(keyed)
            )
        }),
        run_id: subject_id(keyed),
        class: keyed.summary.retention_class_id,
    }
}

fn after_step(keyed: &KeyedSummary) -> RunListCursor {
    RunListCursor::Step {
        step_seq: keyed.key_seq.unwrap_or_else(|| {
            panic!(
                "run {} of a step list has no step number",
                subject_id(keyed)
            )
        }),
    }
}

/// The stored queue states whose public state is `state`.
fn queue_states_of(state: OpenTaskState) -> Vec<i16> {
    let wanted = match state {
        OpenTaskState::Waiting => TaskRunStateCode::Waiting,
        OpenTaskState::WaitsForWorkflowRun => TaskRunStateCode::WaitsForWorkflowRun,
        OpenTaskState::Claimed => TaskRunStateCode::Claimed,
        OpenTaskState::Running => TaskRunStateCode::Running,
        OpenTaskState::Cancelling => TaskRunStateCode::Cancelling,
    };
    AttemptQueueState::ALL
        .iter()
        .filter(|queue_state| queue_state.public_state_code() == wanted)
        .map(|queue_state| queue_state.to_db_code())
        .collect()
}

/// The place below which a page of an open list starts: after its cursor, and
/// before its time bound.
///
/// Errors: a cursor of another list.
fn open_place(after: Option<RunListCursor>, before: RunsBefore) -> Result<RunPlace, ListRunsError> {
    let (run, class) = id_cursor_parts(after)?;
    let after = run.zip(class).unwrap_or(ABOVE_EVERY_RUN);
    Ok(after.min(place_before(before)))
}

/// The stored queue states of the wanted open states, by the index that holds
/// them.
struct WantedEntries {
    waiting: Vec<i16>,
    parked: Vec<i16>,
    held: Vec<i16>,
}

/// Pure.
fn wanted_entries(states: &Wanted<OpenTaskState>) -> WantedEntries {
    let mut wanted = WantedEntries {
        waiting: Vec::new(),
        parked: Vec::new(),
        held: Vec::new(),
    };
    for state in states.as_slice() {
        let part = match state {
            OpenTaskState::Waiting => &mut wanted.waiting,
            OpenTaskState::WaitsForWorkflowRun => &mut wanted.parked,
            OpenTaskState::Claimed | OpenTaskState::Running | OpenTaskState::Cancelling => {
                &mut wanted.held
            }
        };
        part.extend(queue_states_of(*state));
    }
    wanted
}

async fn open_task_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &TaskTarget,
    states: &Wanted<OpenTaskState>,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let (run, class) = open_place(request.after, before)?;
    let wanted = wanted_entries(states);
    let (name, limit) = (name_of_task(target), fetch_rows(request));
    let bound = OPEN_TASK_RUNS
        .bind()
        .value(&name)
        .value(&wanted.waiting)
        .value(&wanted.parked)
        .value(&wanted.held)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, &OPEN_TASK_RUNS, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_id);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

async fn open_workflow_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &WorkflowTarget,
    states: &Wanted<OpenWorkflowState>,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let (run, class) = open_place(request.after, before)?;
    let (mut not_stopped, mut paused) = (Vec::new(), Vec::new());
    for state in states.as_slice() {
        match state {
            OpenWorkflowState::Active => not_stopped.push(WorkflowRunState::Active.to_db_code()),
            OpenWorkflowState::Ending => not_stopped.push(WorkflowRunState::Ending.to_db_code()),
            OpenWorkflowState::Paused => paused.push(WorkflowRunState::Paused.to_db_code()),
        }
    }
    let (name, version) = name_of_workflow(target);
    let limit = fetch_rows(request);
    let bound = OPEN_RUNS_OF_WORKFLOWS
        .bind()
        .value(&name)
        .value(&version)
        .value(&not_stopped)
        .value(&paused)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, &OPEN_RUNS_OF_WORKFLOWS, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_id);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

/// The end position, the run and the class below which a page of an ended list
/// starts.
///
/// Errors: a cursor of another list.
fn ended_place(after: Option<RunListCursor>) -> Result<(i64, Uuid, i16), ListRunsError> {
    match after {
        None => Ok((i64::MAX, Uuid::max(), i16::MAX)),
        Some(RunListCursor::EndedRun {
            end_position,
            run_id,
            class,
        }) => Ok((end_position, run_id, class)),
        Some(
            RunListCursor::RunId { .. }
            | RunListCursor::OpenTask { .. }
            | RunListCursor::Step { .. }
            | RunListCursor::Quarantined(_),
        ) => Err(mismatch()),
    }
}

async fn ended_task_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &TaskTarget,
    ends: &Wanted<RunEndKind>,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let (end_position, run, class) = ended_place(request.after)?;
    let outcomes: Vec<i16> = ends.as_slice().iter().map(|end| end.to_db_code()).collect();
    let (name, before) = (name_of_task(target), before_of(before));
    let limit = fetch_rows(request);
    let bound = ENDED_TASK_RUNS
        .bind()
        .value(&name)
        .value(&outcomes)
        .value(&before)
        .value(&end_position)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, &ENDED_TASK_RUNS, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_end);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

/// What a list of ended workflow runs wants of each version.
struct EndedWorkflows<'a> {
    ends: &'a Wanted<RunEndKind>,
    children: ChildRuns,
    before: RunsBefore,
}

async fn ended_workflow_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &WorkflowTarget,
    wanted: EndedWorkflows<'_>,
) -> Result<RunPage, ListRunsError> {
    let (end_position, run, class) = ended_place(request.after)?;
    let states = ended_state_codes(|end| wanted.ends.as_slice().contains(&end));
    let children = match wanted.children {
        ChildRuns::Included => true,
        ChildRuns::LeftOut => false,
    };
    let (name, version) = name_of_workflow(target);
    let (before, limit) = (before_of(wanted.before), fetch_rows(request));
    let bound = ENDED_WORKFLOW_RUNS
        .bind()
        .value(&name)
        .value(&version)
        .value(&states)
        .value(&children)
        .value(&before)
        .value(&end_position)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, &ENDED_WORKFLOW_RUNS, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_end);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

/// Where a page of the task run list starts: in its open runs, and in its ended
/// runs, which follow them.
struct TaskRunPlaces {
    open: RunPlace,
    /// The end position, the run and its class.
    ended: (i64, Uuid, i16),
}

fn task_run_places(after: Option<RunListCursor>) -> Result<TaskRunPlaces, ListRunsError> {
    let above_every_end = (i64::MAX, Uuid::max(), i16::MAX);
    match after {
        None => Ok(TaskRunPlaces {
            open: ABOVE_EVERY_RUN,
            ended: above_every_end,
        }),
        Some(RunListCursor::OpenTask { run_id, class }) => Ok(TaskRunPlaces {
            open: (run_id, class),
            ended: above_every_end,
        }),
        Some(RunListCursor::EndedRun {
            end_position,
            run_id,
            class,
        }) => Ok(TaskRunPlaces {
            open: BELOW_EVERY_RUN,
            ended: (end_position, run_id, class),
        }),
        Some(
            RunListCursor::RunId { .. }
            | RunListCursor::Step { .. }
            | RunListCursor::Quarantined(_),
        ) => Err(mismatch()),
    }
}

/// How a scope of the task run list is read.
enum TaskRunRead {
    /// By [`HELD_TASK_RUNS`]: the entries in this stored queue state.
    Held(AttemptQueueState),
    /// By [`TASK_RUNS`].
    OpenAndEnded {
        /// 1 the open and the ended runs, 2 the open runs, 3 the ended runs.
        lists: i16,
        /// The stored queue states of the open runs; none: every state.
        open_states: Option<Vec<i16>>,
        outcomes: Vec<i16>,
    },
}

fn task_run_read(scope: TaskRunScope) -> TaskRunRead {
    match scope {
        TaskRunScope::OpenAndNotCompleted => TaskRunRead::OpenAndEnded {
            lists: 1,
            open_states: None,
            outcomes: NotCompletedEnd::outcome_codes(None),
        },
        TaskRunScope::OpenInState(OpenTaskState::Claimed) => {
            TaskRunRead::Held(AttemptQueueState::Claimed)
        }
        TaskRunScope::OpenInState(OpenTaskState::Running) => {
            TaskRunRead::Held(AttemptQueueState::Begun)
        }
        TaskRunScope::OpenInState(OpenTaskState::Cancelling) => {
            TaskRunRead::Held(AttemptQueueState::StopRequested)
        }
        TaskRunScope::OpenInState(
            state @ (OpenTaskState::Waiting | OpenTaskState::WaitsForWorkflowRun),
        ) => TaskRunRead::OpenAndEnded {
            lists: 2,
            open_states: Some(queue_states_of(state)),
            outcomes: NotCompletedEnd::outcome_codes(None),
        },
        TaskRunScope::NotCompleted(end) => TaskRunRead::OpenAndEnded {
            lists: 3,
            open_states: None,
            outcomes: NotCompletedEnd::outcome_codes(end),
        },
    }
}

async fn task_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &TaskTarget,
    scope: TaskRunScope,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let places = task_run_places(request.after)?;
    let (open_run, open_class) = places.open.min(place_before(before));
    let (name, limit) = (name_of_task(target), fetch_rows(request));
    let rows = match task_run_read(scope) {
        TaskRunRead::Held(state) => {
            let state_code = state.to_db_code();
            let bound = HELD_TASK_RUNS
                .bind()
                .value(&name)
                .value(&state_code)
                .value(&open_run)
                .value(&open_class)
                .value(&limit)
                .finish();
            fetch(pool, log, &HELD_TASK_RUNS, bound).await?
        }
        TaskRunRead::OpenAndEnded {
            lists,
            open_states,
            outcomes,
        } => {
            let (end_position, ended_run, ended_class) = places.ended;
            let ended_before = before_of(before);
            let bound = TASK_RUNS
                .bind()
                .value(&lists)
                .value(&name)
                .value(&open_states)
                .value(&outcomes)
                .value(&ended_before)
                .value(&open_run)
                .value(&open_class)
                .value(&end_position)
                .value(&ended_run)
                .value(&ended_class)
                .value(&limit)
                .finish();
            fetch(pool, log, &TASK_RUNS, bound).await?
        }
    };
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_task_run);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

/// How a scope of the workflow run list is read.
enum WorkflowRunRead {
    /// By [`WORKFLOW_RUNS`]: the runs in these ended states (stored codes);
    /// none: every run.
    ById(Option<Vec<i16>>),
    /// By the statement of the index that holds the runs in this state:
    /// [`OPEN_WORKFLOW_RUNS`] or [`STOPPED_WORKFLOW_RUNS`].
    OfState(&'static TypedStatement, WorkflowRunState),
}

fn workflow_run_read(scope: WorkflowRunScope) -> WorkflowRunRead {
    let (open, stopped) = (&OPEN_WORKFLOW_RUNS, &STOPPED_WORKFLOW_RUNS);
    match scope {
        WorkflowRunScope::EveryRun => WorkflowRunRead::ById(None),
        WorkflowRunScope::EndedAs(kind) => {
            WorkflowRunRead::ById(Some(ended_state_codes(|end| end == kind)))
        }
        WorkflowRunScope::InState(code) => match code {
            WorkflowRunStateCode::Active => {
                WorkflowRunRead::OfState(open, WorkflowRunState::Active)
            }
            WorkflowRunStateCode::Ending => {
                WorkflowRunRead::OfState(open, WorkflowRunState::Ending)
            }
            WorkflowRunStateCode::Paused => {
                WorkflowRunRead::OfState(stopped, WorkflowRunState::Paused)
            }
            WorkflowRunStateCode::Quarantined => {
                WorkflowRunRead::OfState(stopped, WorkflowRunState::Quarantined)
            }
            WorkflowRunStateCode::QuarantinedWhileEnding => {
                WorkflowRunRead::OfState(stopped, WorkflowRunState::QuarantinedWhileEnding)
            }
            WorkflowRunStateCode::QuarantinedWhilePaused => {
                WorkflowRunRead::OfState(stopped, WorkflowRunState::QuarantinedWhilePaused)
            }
            WorkflowRunStateCode::Ended => {
                WorkflowRunRead::ById(Some(ended_state_codes(|_every_end| true)))
            }
        },
    }
}

/// The stored codes of the ended states whose end `wanted` takes. Pure.
fn ended_state_codes(wanted: impl Fn(RunEndKind) -> bool) -> Vec<i16> {
    WorkflowRunState::ALL
        .into_iter()
        .filter(|state| state.end_kind().is_some_and(&wanted))
        .map(WorkflowRunState::to_db_code)
        .collect()
}

fn id_cursor_parts(
    after: Option<RunListCursor>,
) -> Result<(Option<Uuid>, Option<i16>), ListRunsError> {
    match after {
        None => Ok((None, None)),
        Some(RunListCursor::RunId { run_id, class }) => Ok((Some(run_id), Some(class))),
        Some(
            RunListCursor::OpenTask { .. }
            | RunListCursor::EndedRun { .. }
            | RunListCursor::Step { .. }
            | RunListCursor::Quarantined(_),
        ) => Err(mismatch()),
    }
}

async fn workflow_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &WorkflowTarget,
    scope: WorkflowRunScope,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let (after_run, after_class) = id_cursor_parts(request.after)?;
    let after = after_run.zip(after_class).unwrap_or(ABOVE_EVERY_RUN);
    let (run, class) = after.min(place_before(before));
    let (name, version) = name_of_workflow(target);
    let limit = fetch_rows(request);
    let rows = match workflow_run_read(scope) {
        WorkflowRunRead::ById(states) => {
            let bound = WORKFLOW_RUNS
                .bind()
                .value(&name)
                .value(&version)
                .value(&states)
                .value(&run)
                .value(&class)
                .value(&limit)
                .finish();
            fetch(pool, log, &WORKFLOW_RUNS, bound).await?
        }
        WorkflowRunRead::OfState(statement, state) => {
            let state_code = state.to_db_code();
            let bound = statement
                .bind()
                .value(&name)
                .value(&version)
                .value(&state_code)
                .value(&run)
                .value(&class)
                .value(&limit)
                .finish();
            fetch(pool, log, statement, bound).await?
        }
    };
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_id);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

/// The stored workflow end states of `end` (failed 8, cancelled 9, expired
/// 10), or of all three.
fn not_completed_workflow_states(end: Option<NotCompletedEnd>) -> Vec<i16> {
    let kinds = match end {
        None => vec![
            WorkflowRunState::Failed,
            WorkflowRunState::Cancelled,
            WorkflowRunState::Expired,
        ],
        Some(NotCompletedEnd::Failed) => vec![WorkflowRunState::Failed],
        Some(NotCompletedEnd::Cancelled) => vec![WorkflowRunState::Cancelled],
        Some(NotCompletedEnd::DeadlinePassed) => vec![WorkflowRunState::Expired],
    };
    kinds
        .into_iter()
        .map(WorkflowRunState::to_db_code)
        .collect()
}

async fn not_completed_workflows(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &WorkflowTarget,
    end: Option<NotCompletedEnd>,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let (xact, run, class) = match request.after {
        None => (None, None, None),
        Some(RunListCursor::EndedRun {
            end_position,
            run_id,
            class,
        }) => (Some(end_position), Some(run_id), Some(class)),
        Some(
            RunListCursor::RunId { .. }
            | RunListCursor::OpenTask { .. }
            | RunListCursor::Step { .. }
            | RunListCursor::Quarantined(_),
        ) => return Err(mismatch()),
    };
    let (name, version) = name_of_workflow(target);
    let states = not_completed_workflow_states(end);
    let (before, limit) = (before_of(before), fetch_rows(request));
    let bound = NOT_COMPLETED_WORKFLOW_RUNS
        .bind()
        .value(&name)
        .value(&version)
        .value(&states)
        .value(&before)
        .value(&xact)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, &NOT_COMPLETED_WORKFLOW_RUNS, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_end);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

async fn by_step(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    statement: &'static TypedStatement,
    run: Uuid,
) -> Result<RunPage, ListRunsError> {
    let step = match request.after {
        None => None,
        Some(RunListCursor::Step { step_seq }) => Some(step_seq),
        Some(
            RunListCursor::RunId { .. }
            | RunListCursor::OpenTask { .. }
            | RunListCursor::EndedRun { .. }
            | RunListCursor::Quarantined(_),
        ) => return Err(mismatch()),
    };
    let limit = fetch_rows(request);
    let bound = statement
        .bind()
        .value(&run)
        .value(&step)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, statement, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_step);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

async fn reruns(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    source: RunSubject,
) -> Result<RunPage, ListRunsError> {
    let (run, class) = id_cursor_parts(request.after)?;
    let (statement, id): (&'static TypedStatement, Uuid) = match source {
        RunSubject::TaskRun(id) => (&TASK_RERUNS, id),
        RunSubject::WorkflowRun(id) => (&WORKFLOW_RERUNS, id),
    };
    let limit = fetch_rows(request);
    let bound = statement
        .bind()
        .value(&id)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, statement, bound).await?;
    let (page, more) = split_page(rows.rows, request.size());
    let next = next_cursor(&page, more, after_id);
    Ok(finish_page(
        rows.position,
        page,
        next,
        RunPageScan::Complete,
    ))
}

async fn live_task_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &TaskTarget,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    live_page(pool, log, request, target, before, LIVE_SCAN_MAXIMUM).await
}

/// One page of the live list that scans at most `scan_limit` open entries.
/// [`list_runs`] passes [`LIVE_SCAN_MAXIMUM`]; a test passes a small bound.
pub(super) async fn live_page(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &TaskTarget,
    before: RunsBefore,
    scan_limit: usize,
) -> Result<RunPage, ListRunsError> {
    let (run, class) = id_cursor_parts(request.after)?;
    let (name, before, limit) = (name_of_task(target), before_of(before), fetch_rows(request));
    let scan_bound = i64::try_from(scan_limit)
        .unwrap_or_else(|_| panic!("the live scan bound {scan_limit} passes i64"));
    let bound = LIVE_TASK_RUNS
        .bind()
        .value(&name)
        .value(&before)
        .value(&run)
        .value(&class)
        .value(&scan_bound)
        .value(&limit)
        .finish();
    let rows = fetch(pool, log, &LIVE_TASK_RUNS, bound).await?;
    let scanned: i64 =
        column(&rows.first, &LIVE_TASK_RUNS, "scan_count").map_err(BrokerError::from)?;
    let last_run: Option<Uuid> =
        column(&rows.first, &LIVE_TASK_RUNS, "scan_last_run").map_err(BrokerError::from)?;
    let last_class: Option<i16> =
        column(&rows.first, &LIVE_TASK_RUNS, "scan_last_class").map_err(BrokerError::from)?;
    let position = rows.position;
    let (page, more) = split_page(rows.rows, request.size());
    let (next, scan) = match (more, scanned >= scan_bound, last_run, last_class) {
        (true, _, _, _) => (next_cursor(&page, true, after_id), RunPageScan::Complete),
        (false, true, Some(run_id), Some(class)) => (
            Some(RunListCursor::RunId { run_id, class }),
            RunPageScan::ScanLimitReached,
        ),
        (false, true, _, _) | (false, false, _, _) => (None, RunPageScan::Complete),
    };
    Ok(finish_page(position, page, next, scan))
}

async fn quarantined(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &WorkflowTarget,
    reasons: &[QuarantineReason],
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let mut list = QuarantinedRunListRequest::first(request.size())?;
    list.reasons = match reasons.is_empty() {
        true => ReasonFilter::Every,
        false => ReasonFilter::Only(reasons.to_vec()),
    };
    list.versions = match target {
        WorkflowTarget::EveryWorkflow => VersionFilter::Every,
        WorkflowTarget::AllVersions { name } => VersionFilter::OfName(name.clone()),
        WorkflowTarget::OneVersion { name, version } => VersionFilter::One {
            workflow_name: name.clone(),
            version: *version,
        },
    };
    list.before = match before {
        RunsBefore::NoBound => QuarantinedBefore::NoBound,
        RunsBefore::Before(at) => QuarantinedBefore::Before(at),
    };
    let list = match request.after {
        None => list,
        Some(RunListCursor::Quarantined(cursor)) => list.next(cursor, request.size())?,
        Some(
            RunListCursor::RunId { .. }
            | RunListCursor::OpenTask { .. }
            | RunListCursor::EndedRun { .. }
            | RunListCursor::Step { .. },
        ) => return Err(mismatch()),
    };
    let page = list_quarantined_runs(pool, log, &list).await?;
    let items = page
        .runs
        .into_iter()
        .map(|run| RunSummary {
            subject: RunSubject::WorkflowRun(run.run.workflow_run_id),
            form: RunForm::of_workflow(run.form),
            pause_reason: run.pause_reason,
            retention_class_id: run.run.retention_class_id,
            name: run.workflow_name,
            workflow_version: Some(run.version),
            state: RunState::Workflow(run.state.run_state().state_code()),
            sent_at: run.started_at,
            end: None,
            quarantine: Some(run.quarantine),
        })
        .collect();
    Ok(RunPage {
        items,
        next_after: page.next.map(RunListCursor::Quarantined),
        position: FeedPositionText::end_of_group(page.position),
        scan: RunPageScan::Complete,
    })
}
