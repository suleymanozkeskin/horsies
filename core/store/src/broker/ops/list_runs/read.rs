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
    ChildRuns, RunFilter, RunListCursor, RunListRequest, RunSubject, RunsBefore, TaskTarget,
    WorkflowTarget,
};
use super::statements::{
    CHILDREN_OF, ENDED_TASK_RUNS, ENDED_WORKFLOW_RUNS, OPEN_TASK_RUNS, OPEN_WORKFLOW_RUNS,
    STEPS_OF, TASK_RERUNS, WORKFLOW_RERUNS,
};
use super::summary::{decode_summary, RunForm, RunState, RunSummary};
use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::history::periods::boundary_uuid_from_time;
use crate::history::reads::pages::PageRequestError;
use crate::workflow_engine::quarantine::list::{
    list_quarantined_runs, QuarantinedBefore, QuarantinedRunListRequest, ReasonFilter,
    VersionFilter,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{BoundStatement, CorePool, Row, TypedStatement};
use perennial_core_model::catalog::{
    QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunState,
};
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_model::wire::forms::broker_ops_list_runs_filter::{
    OpenTaskState, OpenWorkflowState, Wanted,
};

/// One page of a list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPage {
    pub items: Vec<RunSummary>,
    /// The cursor of the next page; `None` after the last page.
    pub next_after: Option<RunListCursor>,
    /// The feed position of the snapshot that read the page.
    pub position: FeedPositionText,
}

/// Why a page cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum ListRunsError {
    #[error(transparent)]
    Page(#[from] PageRequestError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// How a page builds the cursor after its last decoded row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageCursorKind {
    RunId,
    EndedRun,
    Step,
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
        RunFilter::QuarantinedWorkflowRuns {
            target,
            reasons,
            before,
        } => quarantined(pool, log, request, target, reasons, *before).await,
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

fn name_of_task(target: &TaskTarget) -> Option<&str> {
    match target {
        TaskTarget::EveryTask => None,
        TaskTarget::Task { name } => Some(name.as_str()),
    }
}

/// The name and version that a workflow target names.
fn name_of_workflow(target: &WorkflowTarget) -> (Option<&str>, Option<i16>) {
    match target {
        WorkflowTarget::EveryWorkflow => (None, None),
        WorkflowTarget::AllVersions { name } => (Some(name.as_str()), None),
        WorkflowTarget::OneVersion { name, version } => (Some(name.as_str()), Some(*version)),
    }
}

/// A place in a list that is ordered by the run id and the retention class,
/// newest first. A page holds the runs below its place.
type RunPlace = (Uuid, i16);

const ABOVE_EVERY_RUN: RunPlace = (Uuid::max(), i16::MAX);

/// The place below which each run has an id time before `before`. Pure.
fn place_before(before: RunsBefore) -> RunPlace {
    match before {
        RunsBefore::NoBound => ABOVE_EVERY_RUN,
        RunsBefore::Before(at) => (boundary_uuid_from_time(at), i16::MIN),
    }
}

/// Runs `bound` of `statement` and decodes at most `size` rows straight into
/// one pre-sized `RunPage`, checking any `(size + 1)`-th row only for presence
/// and reading cursor key columns only on the last kept row when more follow.
async fn fetch_page(
    pool: &CorePool,
    log: StatementLog,
    statement: &'static TypedStatement,
    bound: BoundStatement<'_>,
    size: usize,
    cursor_kind: PageCursorKind,
) -> Result<RunPage, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let first = rows.first().ok_or(RowDecodeError::Shape {
        statement: statement.name(),
        reason: "no feed counter row: the feed was never seeded".to_owned(),
    })?;
    let position: i64 = column(first, statement, "feed_position")?;
    let mut items = Vec::with_capacity(rows.len().min(size));
    let mut last_row: Option<&Row> = None;
    let mut more = false;
    for row in &rows {
        if items.len() == size {
            let run_id: Option<Uuid> = column(row, statement, "run_id")?;
            if run_id.is_some() {
                more = true;
                break;
            }
            continue;
        }
        if let Some(summary) = decode_summary(statement, row)? {
            items.push(summary);
            last_row = Some(row);
        }
    }
    let next_after = match (more, items.last(), last_row) {
        (true, Some(last), Some(row)) => Some(cursor_of_row(statement, row, last, cursor_kind)?),
        (true | false, _, _) => None,
    };
    Ok(RunPage {
        items,
        next_after,
        position: FeedPositionText::end_of_group(position),
    })
}

fn subject_id(summary: &RunSummary) -> Uuid {
    match summary.subject {
        RunSubject::TaskRun(id) | RunSubject::WorkflowRun(id) => id,
    }
}

fn cursor_of_row(
    statement: &'static TypedStatement,
    row: &Row,
    summary: &RunSummary,
    kind: PageCursorKind,
) -> Result<RunListCursor, BrokerError> {
    match kind {
        PageCursorKind::RunId => Ok(RunListCursor::RunId {
            run_id: subject_id(summary),
            class: summary.retention_class_id,
        }),
        PageCursorKind::EndedRun => {
            let key_time: Option<DateTime<Utc>> = column(row, statement, "key_time")?;
            let key_xact: Option<i64> = column(row, statement, "key_xact")?;
            Ok(RunListCursor::EndedRun {
                ended_at: key_time.unwrap_or_else(|| {
                    panic!(
                        "run {} of a list of ended runs has no end time",
                        subject_id(summary)
                    )
                }),
                end_position: key_xact.unwrap_or_else(|| {
                    panic!(
                        "run {} of a list of ended runs has no end position",
                        subject_id(summary)
                    )
                }),
                run_id: subject_id(summary),
                class: summary.retention_class_id,
            })
        }
        PageCursorKind::Step => {
            let key_seq: Option<i32> = column(row, statement, "key_seq")?;
            Ok(RunListCursor::Step {
                step_seq: key_seq.unwrap_or_else(|| {
                    panic!(
                        "run {} of a step list has no step number",
                        subject_id(summary)
                    )
                }),
            })
        }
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
    Ok(fetch_page(
        pool,
        log,
        &OPEN_TASK_RUNS,
        bound,
        request.size(),
        PageCursorKind::RunId,
    )
    .await?)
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
    let bound = OPEN_WORKFLOW_RUNS
        .bind()
        .value(&name)
        .value(&version)
        .value(&not_stopped)
        .value(&paused)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    Ok(fetch_page(
        pool,
        log,
        &OPEN_WORKFLOW_RUNS,
        bound,
        request.size(),
        PageCursorKind::RunId,
    )
    .await?)
}

/// A place in a list of ended runs: the end time, the end position, the run and
/// the class. A page holds the runs below its place.
type EndPlace = (DateTime<Utc>, i64, Uuid, i16);

/// The place below which a page of an ended list starts: after its cursor, and
/// before its time bound.
///
/// Errors: a cursor of another list.
fn ended_place(
    after: Option<RunListCursor>,
    before: RunsBefore,
) -> Result<EndPlace, ListRunsError> {
    let above_every_end = (DateTime::<Utc>::MAX_UTC, i64::MAX, Uuid::max(), i16::MAX);
    let bound = match before {
        RunsBefore::NoBound => above_every_end,
        RunsBefore::Before(at) => (at, i64::MIN, Uuid::nil(), i16::MIN),
    };
    match after {
        None => Ok(bound),
        Some(RunListCursor::EndedRun {
            ended_at,
            end_position,
            run_id,
            class,
        }) => Ok(bound.min((ended_at, end_position, run_id, class))),
        Some(
            RunListCursor::RunId { .. }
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
    let (ended_at, end_position, run, class) = ended_place(request.after, before)?;
    let outcomes: Vec<i16> = ends.as_slice().iter().map(|end| end.to_db_code()).collect();
    let (name, limit) = (name_of_task(target), fetch_rows(request));
    let bound = ENDED_TASK_RUNS
        .bind()
        .value(&name)
        .value(&outcomes)
        .value(&ended_at)
        .value(&end_position)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    Ok(fetch_page(
        pool,
        log,
        &ENDED_TASK_RUNS,
        bound,
        request.size(),
        PageCursorKind::EndedRun,
    )
    .await?)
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
    let (ended_at, end_position, run, class) = ended_place(request.after, wanted.before)?;
    let states = ended_state_codes(|end| wanted.ends.as_slice().contains(&end));
    let children = match wanted.children {
        ChildRuns::Included => true,
        ChildRuns::LeftOut => false,
    };
    let (name, version) = name_of_workflow(target);
    let limit = fetch_rows(request);
    let bound = ENDED_WORKFLOW_RUNS
        .bind()
        .value(&name)
        .value(&version)
        .value(&states)
        .value(&children)
        .value(&ended_at)
        .value(&end_position)
        .value(&run)
        .value(&class)
        .value(&limit)
        .finish();
    Ok(fetch_page(
        pool,
        log,
        &ENDED_WORKFLOW_RUNS,
        bound,
        request.size(),
        PageCursorKind::EndedRun,
    )
    .await?)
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
            RunListCursor::EndedRun { .. }
            | RunListCursor::Step { .. }
            | RunListCursor::Quarantined(_),
        ) => Err(mismatch()),
    }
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
    Ok(fetch_page(
        pool,
        log,
        statement,
        bound,
        request.size(),
        PageCursorKind::Step,
    )
    .await?)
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
    Ok(fetch_page(
        pool,
        log,
        statement,
        bound,
        request.size(),
        PageCursorKind::RunId,
    )
    .await?)
}

async fn quarantined(
    pool: &CorePool,
    log: StatementLog,
    request: &RunListRequest,
    target: &WorkflowTarget,
    reasons: &Wanted<QuarantineReason>,
    before: RunsBefore,
) -> Result<RunPage, ListRunsError> {
    let mut list = QuarantinedRunListRequest::first(request.size())?;
    list.reasons = ReasonFilter::Only(reasons.as_slice().to_vec());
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
    })
}
