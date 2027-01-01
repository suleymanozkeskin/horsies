//! The decoder of a packed event into the typed event family, and the side
//! reads that it needs.
//!
//! A packed event holds ids; the family holds names. The names come from
//! registry reads (task, workflow version, schedule, error code, signal): a
//! registry row is never deleted, so a name read cannot lose its row, and a
//! name never changes. A failover can lose a row and its id can go to another
//! name, so a process that keeps names must start again then. The one fact row read here is
//! the child process incident row, for its suspect list: a swept row gives
//! `IncidentSuspects::DroppedByRetention`.
//!
//! The decode of one event is pure ([`decode_event`]). The reads of one window
//! are batched: one statement per registry and one for the incidents, for the
//! ids of the whole window.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};

use uuid::Uuid;

use crate::broker::core_rows::{column, read_on, StatementLog};
use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use crate::feed::event::{
    AttemptFailureCode, ChildProcessIncident, CommandFacts, CommandIssuerFacts, DeclaredErrorCode,
    EndRequestReason, FeedEvent, FireRefusalCode, InboxItemKind, IncidentExecutionMode,
    IncidentSuspects, RunOrigin, ScheduleFireRefused, SignalDelivery, SuspectGroup,
    TaskPlacementChange, TaskPlacementChanged, TaskRunEndCause, TaskRunEvent, WakeUpEndFacts,
    WorkflowRunEndCause, WorkflowRunEvent,
};
use crate::feed::held_call_refused::{decode_held_call_refused, needed_name, NeededName};
use crate::feed::incident_suspects::{
    read_payloads, suspect_groups_from_owned, IncidentSuspectsError,
};
use crate::feed::layouts::{
    i16_at, i32_at, split_workflow_event_data, time_at, uuid_at, WorkflowEventTrailer,
    STEP_CHANGE_KIND_OFFSET,
};
use crate::feed::packed::PackedEvent;
use crate::workflow_engine::hooks::end_cause::{ending_event_cause, EndingEventCause};
use crate::workflow_engine::lifecycle::OperatorCommandKind;
use crate::workflow_engine::version_move::MoveDifference;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, QuarantineReason, RunEndKind,
    SeatEndCode, WakeUpEndCode, WorkflowCommand, WorkflowEventKind, WorkflowFailureCause,
    WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode, WorkflowStateChangeCause,
    TASK_CANCELLED_CODE,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::task::error::{ErrorCodeText, ErrorCodeTextRefusal};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;

/// The reserved signal name of the end request of a durable function run.
const END_REQUEST_SIGNAL: &str =
    perennial_core_model::core::declarations::RESERVED_END_REQUEST_SIGNAL;

/// Why a packed event does not decode. The event is refused; nothing is
/// guessed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EventDecodeError {
    #[error("a {kind:?} event has no subject")]
    MissingSubject { kind: FeedEventKind },
    #[error("a {kind:?} event holds the {field} code {code}, which is not in its catalog")]
    CodeNotInCatalog {
        kind: FeedEventKind,
        field: &'static str,
        code: i64,
    },
    #[error("the {registry} id {id} has no registry row")]
    NameNotRegistered { registry: &'static str, id: i64 },
    #[error("a {kind:?} event of an end request has no operator reason")]
    MissingReason { kind: FeedEventKind },
    #[error("the registered error code of {bytes} bytes is refused: {refusal}")]
    ErrorCodeRefused {
        bytes: usize,
        refusal: ErrorCodeTextRefusal,
    },
    #[error("a {kind:?} event holds {bytes} data bytes; its data is {expected}")]
    DataShape {
        kind: FeedEventKind,
        expected: &'static str,
        bytes: usize,
    },
    #[error("the end kind {end:?} names the code {text:?}, which is not in its catalog")]
    EndCodeNotInCatalog { end: RunEndKind, text: String },
    #[error(
        "the end event {event_seq} of a workflow run holds the cause 'ended', which names no end \
         cause: the end of a run that went through its ending carries the cause that entered it"
    )]
    EndEventHoldsEndedCause { event_seq: i64 },
    #[error("a {kind:?} event holds the number {value} for {field}, outside its range")]
    NumberOutOfRange {
        kind: FeedEventKind,
        field: &'static str,
        value: i64,
    },
}

/// The names that a window of events needs, by registry.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Needs {
    task_names: BTreeSet<i32>,
    workflow_versions: BTreeSet<i32>,
    schedule_names: BTreeSet<i32>,
    error_codes: BTreeSet<i32>,
    signal_names: BTreeSet<i32>,
    incidents: BTreeSet<i64>,
}

impl Needs {
    /// The ids of the error codes that the window needs.
    #[cfg(any(test, feature = "test-support"))]
    pub fn error_code_ids(&self) -> &BTreeSet<i32> {
        &self.error_codes
    }

    /// The ids of the signal names that the window needs.
    #[cfg(any(test, feature = "test-support"))]
    pub fn signal_name_ids(&self) -> &BTreeSet<i32> {
        &self.signal_names
    }

    /// The needs of the workflow versions `ids` alone.
    pub(crate) fn of_workflow_versions(ids: BTreeSet<i32>) -> Needs {
        Needs {
            workflow_versions: ids,
            ..Needs::default()
        }
    }
}

/// The facts that the decode of a window reads: names by registry, and the
/// suspect lists of the incident rows.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DecodeFacts {
    pub task_names: HashMap<i32, String>,
    pub workflow_versions: HashMap<i32, (String, u16)>,
    pub schedule_names: HashMap<i32, String>,
    pub error_codes: HashMap<i32, String>,
    pub signal_names: HashMap<i32, String>,
    /// The suspect groups of the incidents whose rows still exist.
    pub incidents: HashMap<i64, Vec<SuspectGroup>>,
}

pub(super) fn id32(number: i64) -> Option<i32> {
    i32::try_from(number).ok()
}

/// The ids that the decode of `events` needs. Pure.
pub fn needs_of<'event>(events: impl IntoIterator<Item = &'event PackedEvent>) -> Needs {
    let mut needs = Needs::default();
    for event in events {
        match event.kind {
            FeedEventKind::TaskRunSent => {
                needs.task_names.extend(id32(event.number));
                if event.code == 2 {
                    needs.schedule_names.extend(i32_at(&event.data, 0));
                }
            }
            FeedEventKind::TaskRunEnded => {
                needs
                    .error_codes
                    .extend(id32(event.number).filter(|id| *id != 0));
            }
            FeedEventKind::AttemptSuperseded => {
                needs.error_codes.extend(i32_at(&event.data, 0));
            }
            FeedEventKind::WorkflowRunStarted => {
                needs.workflow_versions.extend(id32(event.number));
                if event.code == WorkflowOrigin::ScheduleFire.to_db_code() {
                    needs.schedule_names.extend(i32_at(&event.data, 0));
                }
            }
            FeedEventKind::ScheduleFireRefused => {
                needs.schedule_names.extend(id32(event.number));
            }
            FeedEventKind::ChildProcessIncident => {
                needs.incidents.insert(event.number);
            }
            FeedEventKind::TaskPlacementChanged => {
                needs.task_names.extend(id32(event.number));
            }
            FeedEventKind::HeldCallRefused => match needed_name(event) {
                Some(NeededName::TaskName(id)) => needs.task_names.extend([id]),
                Some(NeededName::WorkflowVersion(id)) => needs.workflow_versions.extend([id]),
                None => {}
            },
            FeedEventKind::SignalReceived => {
                needs.signal_names.extend(i32_at(&event.data, 0));
            }
            FeedEventKind::WorkflowRunEvent => {
                needs.signal_names.extend(consumed_signal_name_id(event));
                needs.signal_names.extend(unconsumed_signal_name_id(event));
                needs.signal_names.extend(refused_signal_name_id(event));
                needs.workflow_versions.extend(moved_to_version_id(event));
                needs.error_codes.extend(ended_error_code_id(event));
            }
            FeedEventKind::WakeUpEnded => {}
        }
    }
    needs
}

/// The signal name id of a kind 8 event of the kind "signal consumed" (its
/// data starts with it). Pure.
fn consumed_signal_name_id(event: &PackedEvent) -> Option<i32> {
    let is_consumed = event.code == WorkflowEventKind::SignalConsumed.to_db_code();
    let (body, _) = split_workflow_event_data(&event.data)?;
    let name_id = i32_at(body, 0)?;
    is_consumed.then_some(name_id)
}

/// The signal name id of a kind 8 event of the kind "signal not consumed at
/// the end" (its data starts with it). Pure.
fn unconsumed_signal_name_id(event: &PackedEvent) -> Option<i32> {
    let is_unconsumed = event.code == WorkflowEventKind::UnconsumedSignalAtEnd.to_db_code();
    let (body, _) = split_workflow_event_data(&event.data)?;
    let name_id = i32_at(body, 0)?;
    is_unconsumed.then_some(name_id)
}

/// The signal name id of a refused version move whose difference is a
/// buffered signal that the version does not accept (the third id of its
/// body). Pure.
fn refused_signal_name_id(event: &PackedEvent) -> Option<i32> {
    let is_signal_refusal =
        event.code == WorkflowEventKind::VersionMoveRefused.to_db_code() && event.detail == 4;
    let (body, _) = split_workflow_event_data(&event.data)?;
    let name_id = i32_at(body, 8)?;
    is_signal_refusal.then_some(name_id)
}

/// The version id that a version move event moved to (or was refused to): the
/// second id of its body. Pure.
fn moved_to_version_id(event: &PackedEvent) -> Option<i32> {
    let is_move = event.code == WorkflowEventKind::VersionMoved.to_db_code()
        || event.code == WorkflowEventKind::VersionMoveRefused.to_db_code();
    let (body, _) = split_workflow_event_data(&event.data)?;
    let version_id = i32_at(body, 4)?;
    is_move.then_some(version_id)
}

// ---------------------------------------------------------------------------
// The reads
// ---------------------------------------------------------------------------

/// Why the side reads of a window failed. Nothing changed.
#[derive(Debug, thiserror::Error)]
pub enum FactsReadError {
    #[error("the side read of the feed failed: {0}")]
    Statement(#[source] StatementFailure),
    #[error(transparent)]
    Unreadable(#[from] RowDecodeError),
    #[error(transparent)]
    IncidentSuspects(#[from] IncidentSuspectsError),
}

static READ_TASK_NAMES: TypedStatement = TypedStatement::new(
    "feed_decode_read_task_names",
    "SELECT task_name_id AS id, name FROM perennial.perennial_task_names WHERE task_name_id = ANY($1)",
    &[ParameterType::Int4Array],
);
static READ_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "feed_decode_read_workflow_versions",
    "SELECT v.workflow_version_id AS id, w.name, v.version \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows w ON w.workflow_id = v.workflow_id \
     WHERE v.workflow_version_id = ANY($1)",
    &[ParameterType::Int4Array],
);
static READ_SCHEDULE_NAMES: TypedStatement = TypedStatement::new(
    "feed_decode_read_schedule_names",
    "SELECT schedule_name_id AS id, name FROM perennial.perennial_schedule_names \
     WHERE schedule_name_id = ANY($1)",
    &[ParameterType::Int4Array],
);
static READ_ERROR_CODES: TypedStatement = TypedStatement::new(
    "feed_decode_read_error_codes",
    "SELECT error_code_id AS id, code AS name FROM perennial.perennial_error_codes \
     WHERE error_code_id = ANY($1)",
    &[ParameterType::Int4Array],
);
static READ_SIGNAL_NAMES: TypedStatement = TypedStatement::new(
    "feed_decode_read_signal_names",
    "SELECT signal_name_id AS id, name FROM perennial.perennial_signal_names \
     WHERE signal_name_id = ANY($1)",
    &[ParameterType::Int4Array],
);
/// The names that earlier windows read. No path changes a name, so a process keeps
/// it until it ends; a failover that lost registry rows needs a new process.
#[derive(Debug, Default)]
pub struct NameCache {
    known: Mutex<DecodeFacts>,
}

impl NameCache {
    fn missing(&self, needs: &Needs) -> Needs {
        let known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let absent32 = |wanted: &BTreeSet<i32>, have: &dyn Fn(i32) -> bool| -> BTreeSet<i32> {
            wanted.iter().copied().filter(|id| !have(*id)).collect()
        };
        Needs {
            task_names: absent32(&needs.task_names, &|id| known.task_names.contains_key(&id)),
            workflow_versions: absent32(&needs.workflow_versions, &|id| {
                known.workflow_versions.contains_key(&id)
            }),
            schedule_names: absent32(&needs.schedule_names, &|id| {
                known.schedule_names.contains_key(&id)
            }),
            error_codes: absent32(&needs.error_codes, &|id| {
                known.error_codes.contains_key(&id)
            }),
            signal_names: absent32(&needs.signal_names, &|id| {
                known.signal_names.contains_key(&id)
            }),
            incidents: needs.incidents.clone(),
        }
    }

    fn versions_of(&self, ids: &BTreeSet<i32>) -> HashMap<i32, (String, u16)> {
        let known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        ids.iter()
            .filter_map(|id| known.workflow_versions.get(id).map(|v| (*id, v.clone())))
            .collect()
    }

    fn remember(&self, read: &DecodeFacts) {
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        for (&id, name) in &read.task_names {
            let _ = known.task_names.entry(id).or_insert_with(|| name.clone());
        }
        for (&id, value) in &read.workflow_versions {
            let _ = known
                .workflow_versions
                .entry(id)
                .or_insert_with(|| value.clone());
        }
        for (&id, name) in &read.schedule_names {
            let _ = known
                .schedule_names
                .entry(id)
                .or_insert_with(|| name.clone());
        }
        for (&id, name) in &read.error_codes {
            let _ = known.error_codes.entry(id).or_insert_with(|| name.clone());
        }
        for (&id, name) in &read.signal_names {
            let _ = known.signal_names.entry(id).or_insert_with(|| name.clone());
        }
    }

    fn answer(&self, needs: &Needs, incidents: HashMap<i64, Vec<SuspectGroup>>) -> DecodeFacts {
        let known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        DecodeFacts {
            task_names: needs
                .task_names
                .iter()
                .filter_map(|&id| known.task_names.get(&id).map(|name| (id, name.clone())))
                .collect(),
            workflow_versions: needs
                .workflow_versions
                .iter()
                .filter_map(|&id| known.workflow_versions.get(&id).map(|v| (id, v.clone())))
                .collect(),
            schedule_names: needs
                .schedule_names
                .iter()
                .filter_map(|&id| known.schedule_names.get(&id).map(|name| (id, name.clone())))
                .collect(),
            error_codes: needs
                .error_codes
                .iter()
                .filter_map(|&id| known.error_codes.get(&id).map(|name| (id, name.clone())))
                .collect(),
            signal_names: needs
                .signal_names
                .iter()
                .filter_map(|&id| known.signal_names.get(&id).map(|name| (id, name.clone())))
                .collect(),
            incidents,
        }
    }
}

/// Reads the facts that `needs` names, from the cache and the registries.
///
/// Effects: none on the database (reads). The names it reads enter `cache`.
///
/// Errors: [`FactsReadError`].
pub async fn read_facts(
    pool: &CorePool,
    log: StatementLog,
    cache: &NameCache,
    needs: &Needs,
) -> Result<DecodeFacts, FactsReadError> {
    let missing = cache.missing(needs);
    let read = DecodeFacts {
        task_names: read_names(pool, log, &READ_TASK_NAMES, &missing.task_names).await?,
        schedule_names: read_names(pool, log, &READ_SCHEDULE_NAMES, &missing.schedule_names)
            .await?,
        error_codes: read_names(pool, log, &READ_ERROR_CODES, &missing.error_codes).await?,
        signal_names: read_names(pool, log, &READ_SIGNAL_NAMES, &missing.signal_names).await?,
        workflow_versions: read_versions(pool, log, &missing.workflow_versions).await?,
        incidents: HashMap::new(),
    };
    cache.remember(&read);
    let incidents = read_incident_groups(pool, log, cache, &needs.incidents).await?;
    Ok(cache.answer(needs, incidents))
}

/// The suspect groups of the incidents in `wanted` whose rows still exist. The
/// workflow versions that their groups name come from the registry (through
/// the cache).
async fn read_incident_groups(
    pool: &CorePool,
    log: StatementLog,
    cache: &NameCache,
    wanted: &BTreeSet<i64>,
) -> Result<HashMap<i64, Vec<SuspectGroup>>, FactsReadError> {
    let payloads = read_payloads(pool, log, wanted).await?;
    let version_ids: BTreeSet<i32> = payloads
        .values()
        .flat_map(|payload| payload.workflow_groups.iter())
        .map(|group| group.workflow_version_id)
        .collect();
    let missing = cache.missing(&Needs::of_workflow_versions(version_ids.clone()));
    let read = read_versions(pool, log, &missing.workflow_versions).await?;
    cache.remember(&DecodeFacts {
        workflow_versions: read,
        ..DecodeFacts::default()
    });
    let versions = cache.versions_of(&version_ids);
    let mut groups = HashMap::with_capacity(payloads.len());
    for (incident_id, payload) in payloads {
        groups.insert(
            incident_id,
            suspect_groups_from_owned(incident_id, payload, &versions)?,
        );
    }
    Ok(groups)
}

#[compiled_once]
async fn rows_of(
    pool: &CorePool,
    log: StatementLog,
    statement: &'static TypedStatement,
    ids: &[i32],
) -> Result<Vec<tokio_postgres::Row>, FactsReadError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = pool
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .map_err(|cause| {
            FactsReadError::Statement(StatementFailure::NotSent {
                statement: statement.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    read_on(
        &mut connection,
        log,
        &statement.bind().value(&ids).finish(),
        deadline,
    )
    .await
    .map_err(FactsReadError::Statement)
}

#[compiled_once]
async fn read_names(
    pool: &CorePool,
    log: StatementLog,
    statement: &'static TypedStatement,
    wanted: &BTreeSet<i32>,
) -> Result<HashMap<i32, String>, FactsReadError> {
    if wanted.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<i32> = wanted.iter().copied().collect();
    let mut names = HashMap::with_capacity(ids.len());
    for row in rows_of(pool, log, statement, &ids).await? {
        names.insert(
            column(&row, statement, "id")?,
            column(&row, statement, "name")?,
        );
    }
    Ok(names)
}

#[compiled_once]
async fn read_versions(
    pool: &CorePool,
    log: StatementLog,
    wanted: &BTreeSet<i32>,
) -> Result<HashMap<i32, (String, u16)>, FactsReadError> {
    if wanted.is_empty() {
        return Ok(HashMap::new());
    }
    let ids: Vec<i32> = wanted.iter().copied().collect();
    let mut versions = HashMap::with_capacity(ids.len());
    for row in rows_of(pool, log, &READ_WORKFLOW_VERSIONS, &ids).await? {
        let version: i16 = column(&row, &READ_WORKFLOW_VERSIONS, "version")?;
        let version = u16::try_from(version).map_err(|_| RowDecodeError::Shape {
            statement: READ_WORKFLOW_VERSIONS.name(),
            reason: format!("the version {version} is negative"),
        })?;
        versions.insert(
            column(&row, &READ_WORKFLOW_VERSIONS, "id")?,
            (column(&row, &READ_WORKFLOW_VERSIONS, "name")?, version),
        );
    }
    Ok(versions)
}

// ---------------------------------------------------------------------------
// The decode
// ---------------------------------------------------------------------------

/// Decodes one packed event. Pure.
///
/// Errors: [`EventDecodeError`].
pub fn decode_event(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    match event.kind {
        FeedEventKind::TaskRunSent => decode_task_sent(event, facts),
        FeedEventKind::TaskRunEnded => decode_task_ended(event, facts),
        FeedEventKind::AttemptSuperseded => decode_attempt_superseded(event, facts),
        FeedEventKind::WorkflowRunStarted => decode_workflow_started(event, facts),
        FeedEventKind::SignalReceived => decode_signal_received(event, facts),
        FeedEventKind::WakeUpEnded => decode_wake_up_ended(event),
        FeedEventKind::WorkflowRunEvent => decode_workflow_event(event, facts),
        FeedEventKind::ChildProcessIncident => decode_incident(event, facts),
        FeedEventKind::ScheduleFireRefused => decode_fire_refused(event, facts),
        FeedEventKind::HeldCallRefused => decode_held_call_refused(event, facts),
        FeedEventKind::TaskPlacementChanged => decode_task_placement(event, facts),
    }
}

/// The change of a task's placement: `code` is the placement after it, and `detail`
/// its cause (the list at `perennial_feed_pending` in `0001_schema.sql`).
fn decode_task_placement(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let unknown = || EventDecodeError::CodeNotInCatalog {
        kind: event.kind,
        field: "placement cause",
        code: i64::from(event.detail),
    };
    let reason = || event.reason.clone().ok_or_else(unknown);
    let change = match (event.code, event.detail) {
        (3, 1) => TaskPlacementChange::CrashedAlone {
            task_run_id: subject(event)?,
        },
        (3, 2) => TaskPlacementChange::BlockedEventLoop {
            task_run_id: subject(event)?,
        },
        (3, 3) => TaskPlacementChange::Stuck {
            task_run_id: subject(event)?,
        },
        (3, 7) => TaskPlacementChange::PassedMemoryLimitAlone {
            task_run_id: subject(event)?,
        },
        (4, 4) => TaskPlacementChange::SetAloneByOperator { reason: reason()? },
        (1, 5) => TaskPlacementChange::RanWithoutCrash,
        (1, 6) => TaskPlacementChange::SharedAgainByOperator { reason: reason()? },
        (_, _) => return Err(unknown()),
    };
    Ok(FeedEvent::TaskPlacementChanged(TaskPlacementChanged {
        task: name_of(&facts.task_names, "task name", event.number)?,
        change,
        changed_at: event.at,
    }))
}

pub(super) fn subject(event: &PackedEvent) -> Result<Uuid, EventDecodeError> {
    event
        .subject
        .ok_or(EventDecodeError::MissingSubject { kind: event.kind })
}

pub(super) fn name_of(
    names: &HashMap<i32, String>,
    registry: &'static str,
    number: i64,
) -> Result<String, EventDecodeError> {
    id32(number)
        .and_then(|id| names.get(&id))
        .cloned()
        .ok_or(EventDecodeError::NameNotRegistered {
            registry,
            id: number,
        })
}

fn required_other(event: &PackedEvent, expected: &'static str) -> Result<Uuid, EventDecodeError> {
    event.other.ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected,
        bytes: event.data.len(),
    })
}

fn task_run_id(id: Uuid) -> perennial_core_model::refusal::RunId {
    perennial_core_model::refusal::RunId::Task(perennial_core_model::refusal::TaskRunId::new(id))
}

fn workflow_run_id(id: Uuid) -> perennial_core_model::refusal::RunId {
    perennial_core_model::refusal::RunId::Workflow(
        perennial_core_model::refusal::WorkflowRunId::new(id),
    )
}

/// The origin of a task run (`code` 1 to 8 of a kind 1 event) with the facts
/// that its data holds (see the layouts module).
fn task_origin(event: &PackedEvent, facts: &DecodeFacts) -> Result<RunOrigin, EventDecodeError> {
    let data = event.data.as_slice();
    match event.code {
        1 => Ok(RunOrigin::SentByCaller),
        2 => scheduled_fire(event, facts),
        3 => {
            let source = uuid_at(data, 0).ok_or(EventDecodeError::DataShape {
                kind: event.kind,
                expected: "16 bytes: source task run id",
                bytes: data.len(),
            })?;
            Ok(RunOrigin::RerunOf {
                source: task_run_id(source),
            })
        }
        4 | 7 => Ok(RunOrigin::SentByRun {
            run: workflow_run_id(required_other(event, "sending workflow run id")?),
            step: Some(step_of(event, data)?),
        }),
        5 => Ok(RunOrigin::EndHookOf {
            run: required_other(event, "hook subject workflow run id")?,
            step: Some(step_of(event, data)?),
        }),
        6 => Ok(RunOrigin::EndHookOf {
            run: required_other(event, "hook subject workflow run id")?,
            step: None,
        }),
        8 => Ok(RunOrigin::SentByRun {
            run: task_run_id(required_other(event, "sending task run id")?),
            step: None,
        }),
        code => Err(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "task run origin",
            code: i64::from(code),
        }),
    }
}

/// The 1-based step number that the first four bytes of `data` hold.
fn step_of(event: &PackedEvent, data: &[u8]) -> Result<u32, EventDecodeError> {
    let raw = i32_at(data, 0).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "4 bytes: 1-based step number",
        bytes: data.len(),
    })?;
    u32::try_from(raw)
        .ok()
        .filter(|step| *step >= 1)
        .ok_or(EventDecodeError::NumberOutOfRange {
            kind: event.kind,
            field: "step",
            value: i64::from(raw),
        })
}

/// A scheduled fire: the schedule name id and the fire time of the data.
fn scheduled_fire(event: &PackedEvent, facts: &DecodeFacts) -> Result<RunOrigin, EventDecodeError> {
    let data = event.data.as_slice();
    let schedule_id = i32_at(data, 0).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "12 bytes: schedule name id and fire time",
        bytes: data.len(),
    })?;
    let schedule = name_of(
        &facts.schedule_names,
        "schedule name",
        i64::from(schedule_id),
    )?;
    let fire_time = time_at(data, 4).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "12 bytes: schedule name id and fire time",
        bytes: data.len(),
    })?;
    Ok(RunOrigin::ScheduledFire {
        schedule,
        fire_time,
    })
}

fn decode_task_sent(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    Ok(FeedEvent::TaskRun(TaskRunEvent::Sent {
        run: subject(event)?,
        task_name: name_of(&facts.task_names, "task name", event.number)?,
        origin: task_origin(event, facts)?,
    }))
}

fn decode_task_ended(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let end = RunEndKind::from_db_code(event.code).ok_or(EventDecodeError::CodeNotInCatalog {
        kind: event.kind,
        field: "outcome",
        code: i64::from(event.code),
    })?;
    let cause = match end {
        RunEndKind::Completed => TaskRunEndCause::NoCause,
        RunEndKind::Failed | RunEndKind::Cancelled | RunEndKind::DeadlinePassed => {
            let text = name_of(&facts.error_codes, "error code", event.number)?;
            end_cause_of(end, text)?
        }
    };
    Ok(FeedEvent::TaskRun(TaskRunEvent::Ended {
        run: subject(event)?,
        end,
        cause,
    }))
}

/// The cause of an end kind other than completed, by its registered code
/// text. A failed end whose code is no built-in code is a declared error.
pub(crate) fn end_cause_of(
    end: RunEndKind,
    text: String,
) -> Result<TaskRunEndCause, EventDecodeError> {
    let refused = |text: String| EventDecodeError::EndCodeNotInCatalog { end, text };
    match end {
        RunEndKind::Completed => Ok(TaskRunEndCause::NoCause),
        RunEndKind::Failed => match BuiltInCode::from_str_code(&text) {
            Some(code) => Ok(TaskRunEndCause::BuiltIn(code)),
            None => declared_error_of(&text).map(TaskRunEndCause::DeclaredError),
        },
        RunEndKind::Cancelled => match text.as_str() {
            TASK_CANCELLED_CODE => Ok(TaskRunEndCause::StoppedAtStopRequest),
            _ => CancelCause::from_str_code(&text)
                .map(TaskRunEndCause::Cancel)
                .ok_or_else(|| refused(text)),
        },
        RunEndKind::DeadlinePassed => DeadlineCause::from_str_code(&text)
            .map(TaskRunEndCause::Deadline)
            .ok_or_else(|| refused(text)),
    }
}

/// The step change event `event` of the run `run`, at the step `step`.
fn step_recorded(
    event: &PackedEvent,
    body: &[u8],
    run: Uuid,
    step: u32,
) -> Result<WorkflowRunEvent, EventDecodeError> {
    Ok(WorkflowRunEvent::StepRecorded {
        run,
        event_seq: event.number,
        step,
        kind: step_kind_of(event, body)?,
        state: step_state_of(event)?,
    })
}

/// The state that a step change event holds: its stored code.
fn step_state_of(event: &PackedEvent) -> Result<WorkflowStepState, EventDecodeError> {
    WorkflowStepState::from_db_code(event.detail).ok_or(EventDecodeError::CodeNotInCatalog {
        kind: event.kind,
        field: "step_state",
        code: i64::from(event.detail),
    })
}

fn decode_attempt_superseded(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let ended_how =
        SeatEndCode::from_db_code(event.code).ok_or(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "ended_how",
            code: i64::from(event.code),
        })?;
    let attempt = u32::try_from(event.number).map_err(|_| EventDecodeError::NumberOutOfRange {
        kind: event.kind,
        field: "attempt",
        value: event.number,
    })?;
    let error_code_id = i32_at(&event.data, 0).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "4 bytes: superseded attempt error code id",
        bytes: event.data.len(),
    })?;
    let text = name_of(&facts.error_codes, "error code", i64::from(error_code_id))?;
    let code = match BuiltInCode::from_str_code(&text) {
        Some(code) => AttemptFailureCode::BuiltIn(code),
        None => AttemptFailureCode::DeclaredError(declared_error_of(&text)?),
    };
    Ok(FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded {
        run: subject(event)?,
        attempt,
        ended_how,
        code,
    }))
}

fn workflow_origin(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<RunOrigin, EventDecodeError> {
    let origin =
        WorkflowOrigin::from_db_code(event.code).ok_or(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "workflow origin",
            code: i64::from(event.code),
        })?;
    Ok(match origin {
        WorkflowOrigin::CallerStart => RunOrigin::SentByCaller,
        WorkflowOrigin::ScheduleFire => scheduled_fire(event, facts)?,
        WorkflowOrigin::ChildStart | WorkflowOrigin::DurableStart => RunOrigin::SentByRun {
            run: workflow_run_id(required_other(event, "starting workflow run id")?),
            step: Some(step_of(event, &event.data)?),
        },
        WorkflowOrigin::StartedByTaskRun => RunOrigin::SentByRun {
            run: task_run_id(required_other(event, "starting task run id")?),
            step: None,
        },
        WorkflowOrigin::Rerun => RunOrigin::RerunOf {
            source: workflow_run_id(required_other(event, "rerun source workflow run id")?),
        },
        // A hook of a run (not of a step) packs no step: empty data is `None`.
        WorkflowOrigin::EndHook => RunOrigin::EndHookOf {
            run: required_other(event, "hook subject workflow run id")?,
            step: match event.data.is_empty() {
                true => None,
                false => Some(step_of(event, &event.data)?),
            },
        },
    })
}

fn decode_workflow_started(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let (workflow_name, workflow_version) = id32(event.number)
        .and_then(|id| facts.workflow_versions.get(&id))
        .cloned()
        .ok_or(EventDecodeError::NameNotRegistered {
            registry: "workflow version",
            id: event.number,
        })?;
    Ok(FeedEvent::WorkflowRun(WorkflowRunEvent::Started {
        run: subject(event)?,
        workflow_name,
        workflow_version,
        origin: workflow_origin(event, facts)?,
    }))
}

/// The signal name of the first four bytes of `data`.
fn signal_name_of_data(
    kind: FeedEventKind,
    data: &[u8],
    facts: &DecodeFacts,
) -> Result<String, EventDecodeError> {
    let id = i32_at(data, 0).ok_or(EventDecodeError::DataShape {
        kind,
        expected: "4 bytes: signal name id",
        bytes: data.len(),
    })?;
    name_of(&facts.signal_names, "signal name", i64::from(id))
}

fn signal_name_of(event: &PackedEvent, facts: &DecodeFacts) -> Result<String, EventDecodeError> {
    signal_name_of_data(event.kind, &event.data, facts)
}

/// A kind 5 event: a plain signal, or the end request (the signal of the
/// reserved name).
fn decode_signal_received(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let run = subject(event)?;
    let signal = signal_name_of(event, facts)?;
    if is_end_request_signal(&signal) {
        let window_ends_at = time_at(&event.data, 4).ok_or(EventDecodeError::DataShape {
            kind: event.kind,
            expected: "12 bytes: reserved signal name id and end window time",
            bytes: event.data.len(),
        })?;
        let reason = event
            .reason
            .clone()
            .ok_or(EventDecodeError::MissingReason { kind: event.kind })?;
        return Ok(FeedEvent::WorkflowRun(WorkflowRunEvent::EndRequested {
            run,
            window_ends_at,
            reason: EndRequestReason::Given(reason),
        }));
    }
    let delivery = match event.code {
        1 => SignalDelivery::Delivered,
        2 => SignalDelivery::Buffered,
        code => {
            return Err(EventDecodeError::CodeNotInCatalog {
                kind: event.kind,
                field: "accept answer",
                code: i64::from(code),
            })
        }
    };
    Ok(FeedEvent::WorkflowRun(WorkflowRunEvent::SignalAccepted {
        run,
        signal,
        delivery,
    }))
}

/// Bytes of the data of a kind 7 event: began_at 8, worker 4, steps 4, exit 4.
const WAKE_UP_DATA_BYTES: usize = 20;

fn decode_wake_up_ended(event: &PackedEvent) -> Result<FeedEvent, EventDecodeError> {
    let data = <[u8; WAKE_UP_DATA_BYTES]>::try_from(event.data.as_slice()).map_err(|_| {
        EventDecodeError::DataShape {
            kind: event.kind,
            expected: "20 bytes: began_at, worker, steps recorded, exit value",
            bytes: event.data.len(),
        }
    })?;
    let be8 = |from: usize| -> [u8; 8] {
        let mut out = [0_u8; 8];
        out.copy_from_slice(&data[from..from + 8]);
        out
    };
    let be4 = |from: usize| -> [u8; 4] {
        let mut out = [0_u8; 4];
        out.copy_from_slice(&data[from..from + 4]);
        out
    };
    let began_at = crate::feed::packed::time_of_stored(i64::from_be_bytes(be8(0))).ok_or(
        EventDecodeError::NumberOutOfRange {
            kind: event.kind,
            field: "began_at",
            value: i64::from_be_bytes(be8(0)),
        },
    )?;
    let ended_how =
        WakeUpEndCode::from_db_code(event.code).ok_or(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "ended_how",
            code: i64::from(event.code),
        })?;
    let exit_kind = match event.detail {
        0 => None,
        code => Some(ChildProcessExitKind::from_db_code(code).ok_or(
            EventDecodeError::CodeNotInCatalog {
                kind: event.kind,
                field: "exit_kind",
                code: i64::from(code),
            },
        )?),
    };
    let exit_value = exit_kind
        .filter(|kind| kind.requires_exit_value())
        .map(|_| i32::from_be_bytes(be4(16)));
    Ok(FeedEvent::WorkflowRun(WorkflowRunEvent::WakeUpEnded {
        run: subject(event)?,
        facts: WakeUpEndFacts {
            generation: event.number,
            began_at,
            ended_at: event.at,
            worker_id: i32::from_be_bytes(be4(8)),
            steps_recorded: i32::from_be_bytes(be4(12)),
            ended_how,
            exit_kind,
            exit_value,
        },
    }))
}

/// Bytes of the data of a kind 9 event: worker 4, exit value 4, suspect count 2.
const INCIDENT_DATA_BYTES: usize = 10;

fn decode_incident(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let execution_mode = match event.code {
        2 => IncidentExecutionMode::SharedAsync,
        3 => IncidentExecutionMode::SharedThread,
        code => {
            return Err(EventDecodeError::CodeNotInCatalog {
                kind: event.kind,
                field: "execution mode",
                code: i64::from(code),
            })
        }
    };
    let exit_kind = ChildProcessExitKind::from_db_code(event.detail).ok_or(
        EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "exit_kind",
            code: i64::from(event.detail),
        },
    )?;
    let data = <[u8; INCIDENT_DATA_BYTES]>::try_from(event.data.as_slice()).map_err(|_| {
        EventDecodeError::DataShape {
            kind: event.kind,
            expected: "10 bytes: worker, exit value, suspect count",
            bytes: event.data.len(),
        }
    })?;
    let suspect_count = i16::from_be_bytes([data[8], data[9]]);
    let suspects = facts.incidents.get(&event.number).cloned().map_or(
        IncidentSuspects::DroppedByRetention,
        IncidentSuspects::Groups,
    );
    Ok(FeedEvent::ChildProcessIncident(ChildProcessIncident {
        incident_id: event.number,
        at: event.at,
        execution_mode,
        exit_kind,
        worker_id: i32::from_be_bytes([data[0], data[1], data[2], data[3]]),
        exit_value: Some(i32::from_be_bytes([data[4], data[5], data[6], data[7]]))
            .filter(|_| exit_kind.requires_exit_value()),
        suspect_count: u16::try_from(suspect_count).map_err(|_| {
            EventDecodeError::NumberOutOfRange {
                kind: event.kind,
                field: "suspect count",
                value: i64::from(suspect_count),
            }
        })?,
        suspects,
    }))
}

fn decode_fire_refused(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let code = match event.code {
        1 => FireRefusalCode::IdRangeClosed,
        2 => FireRefusalCode::RunLimitFull,
        3 => FireRefusalCode::QueueNotServedForTaskMode,
        4 => FireRefusalCode::ValueOverRegisteredLimit,
        5 => FireRefusalCode::FireTimeTakenByAnotherRun,
        6 => FireRefusalCode::LimitKeyInvalid,
        7 => FireRefusalCode::StoredInputUnreadable,
        8 => FireRefusalCode::TargetIsNotAQueuedTask,
        other => {
            return Err(EventDecodeError::CodeNotInCatalog {
                kind: event.kind,
                field: "refusal cause",
                code: i64::from(other),
            })
        }
    };
    let data =
        <[u8; 12]>::try_from(event.data.as_slice()).map_err(|_| EventDecodeError::DataShape {
            kind: event.kind,
            expected: "12 bytes: refused_at, skipped_before",
            bytes: event.data.len(),
        })?;
    let mut micros_bytes = [0_u8; 8];
    micros_bytes.copy_from_slice(&data[..8]);
    let mut skipped_bytes = [0_u8; 4];
    skipped_bytes.copy_from_slice(&data[8..]);
    let refused_micros = i64::from_be_bytes(micros_bytes);
    let skipped = i32::from_be_bytes(skipped_bytes);
    Ok(FeedEvent::ScheduleFireRefused(ScheduleFireRefused {
        schedule: name_of(&facts.schedule_names, "schedule name", event.number)?,
        fire_time: event.at,
        code,
        refused_at: crate::feed::packed::time_of_stored(refused_micros).ok_or(
            EventDecodeError::NumberOutOfRange {
                kind: event.kind,
                field: "refused_at",
                value: refused_micros,
            },
        )?,
        skipped_before: u32::try_from(skipped).map_err(|_| EventDecodeError::NumberOutOfRange {
            kind: event.kind,
            field: "skipped_before",
            value: i64::from(skipped),
        })?,
    }))
}

// ---------------------------------------------------------------------------
// Kind 8: the stored workflow run events
// ---------------------------------------------------------------------------

/// The command of a workflow run that a no-state-change event records: its
/// stored code.
fn command_action_of(event: &PackedEvent) -> Result<WorkflowCommand, EventDecodeError> {
    OperatorCommandKind::from_db_code(event.detail)
        .and_then(OperatorCommandKind::workflow_command)
        .ok_or(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "command",
            code: i64::from(event.detail),
        })
}

/// The command facts of the data of a state change or a command event: 16
/// bytes (an operator), 32 (a task run) or 36 (a durable function run).
/// Empty data: no command.
fn command_facts(
    event: &PackedEvent,
    data: &[u8],
) -> Result<Option<CommandFacts>, EventDecodeError> {
    let id_at = |from: usize| -> Option<Uuid> { Uuid::from_slice(data.get(from..from + 16)?).ok() };
    let shape = || EventDecodeError::DataShape {
        kind: event.kind,
        expected: "empty, or 16, 32 or 36 bytes of command ids",
        bytes: data.len(),
    };
    let issued_by = match data.len() {
        0 => return Ok(None),
        16 => CommandIssuerFacts::Operator,
        32 => CommandIssuerFacts::TaskRun {
            task_run: id_at(16).ok_or_else(shape)?,
        },
        36 => CommandIssuerFacts::DurableRun {
            workflow_run: id_at(16).ok_or_else(shape)?,
            step: i32::from_be_bytes(data[32..36].try_into().map_err(|_| shape())?),
        },
        _ => return Err(shape()),
    };
    Ok(Some(CommandFacts {
        command_id: id_at(0).ok_or_else(shape)?,
        issued_by,
    }))
}

/// The kind of the step of a step change event.
fn step_kind_of(event: &PackedEvent, body: &[u8]) -> Result<WorkflowStepKind, EventDecodeError> {
    let code = i16_at(body, STEP_CHANGE_KIND_OFFSET).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "step kind code in step change event body",
        bytes: body.len(),
    })?;
    WorkflowStepKind::from_db_code(code).ok_or(EventDecodeError::CodeNotInCatalog {
        kind: event.kind,
        field: "step kind",
        code: i64::from(code),
    })
}

fn inbox_item_kind(event: &PackedEvent) -> Result<InboxItemKind, EventDecodeError> {
    match event.detail {
        1 => Ok(InboxItemKind::StepEnded),
        2 => Ok(InboxItemKind::SignalArrived),
        3 => Ok(InboxItemKind::ChildEnded),
        4 => Ok(InboxItemKind::Command),
        5 => Ok(InboxItemKind::OtherRunChanged),
        6 => Ok(InboxItemKind::ReplyArrived),
        code => Err(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "inbox kind",
            code: i64::from(code),
        }),
    }
}

fn kept_child_id(event: &PackedEvent, body: &[u8]) -> Result<Uuid, EventDecodeError> {
    uuid_at(body, 0).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "16 bytes: kept child workflow run id",
        bytes: body.len(),
    })
}

fn require_trailer_step(
    event: &PackedEvent,
    body_len: usize,
    step: Option<u32>,
) -> Result<u32, EventDecodeError> {
    step.ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "1-based step number in workflow event trailer",
        bytes: body_len,
    })
}

fn decode_workflow_event(
    event: &PackedEvent,
    facts: &DecodeFacts,
) -> Result<FeedEvent, EventDecodeError> {
    let stored_kind =
        WorkflowEventKind::from_db_code(event.code).ok_or(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "workflow event kind",
            code: i64::from(event.code),
        })?;
    let run = subject(event)?;
    let (body, trailer) =
        split_workflow_event_data(&event.data).ok_or(EventDecodeError::DataShape {
            kind: event.kind,
            expected: "a body and a trailer of 6 bytes",
            bytes: event.data.len(),
        })?;
    let decoded = decode_workflow_event_body(stored_kind, event, body, trailer, run, facts)?;
    Ok(FeedEvent::WorkflowRun(decoded))
}

fn decode_workflow_event_body(
    stored_kind: WorkflowEventKind,
    event: &PackedEvent,
    body: &[u8],
    trailer: WorkflowEventTrailer,
    run: Uuid,
    facts: &DecodeFacts,
) -> Result<WorkflowRunEvent, EventDecodeError> {
    let step = trailer
        .step
        .and_then(|s| u32::try_from(s).ok().filter(|&n| n >= 1));
    let seq = event.number;
    match stored_kind {
        WorkflowEventKind::StateChange => match ended_state_of(trailer) {
            Some(end) => ended(event, body, run, end, facts),
            None => state_changed(event, body, run, trailer),
        },
        WorkflowEventKind::Quarantined => quarantined(event, run),
        WorkflowEventKind::NonTaskStepChange => step_recorded(
            event,
            body,
            run,
            require_trailer_step(event, body.len(), step)?,
        ),
        WorkflowEventKind::UnconsumedSignalAtEnd => Ok(WorkflowRunEvent::SignalNotConsumedAtEnd {
            run,
            event_seq: seq,
            signal: signal_name_of_data(event.kind, body, facts)?,
        }),
        WorkflowEventKind::DuplicateInboxDropped => {
            Ok(WorkflowRunEvent::DuplicateInboxItemDropped {
                run,
                item_kind: inbox_item_kind(event)?,
            })
        }
        WorkflowEventKind::ChildStepKeptRunning => Ok(WorkflowRunEvent::ChildStepKeptRunning {
            run,
            event_seq: seq,
            step: require_trailer_step(event, body.len(), step)?,
            child: kept_child_id(event, body)?,
        }),
        WorkflowEventKind::NoStateChangeCommand => Ok(WorkflowRunEvent::CommandApplied {
            run,
            event_seq: seq,
            action: command_action_of(event)?,
            command: command_facts(event, body)?,
            reason: event.reason.clone(),
        }),
        WorkflowEventKind::VersionMoveRefused => Ok(WorkflowRunEvent::VersionMoveRefused {
            run,
            event_seq: seq,
            version: version_of(event, body, facts)?,
            detail: move_refusal_detail(event, body, facts)?,
        }),
        WorkflowEventKind::VersionMoved => Ok(WorkflowRunEvent::VersionMoved {
            run,
            event_seq: seq,
            version: version_of(event, body, facts)?,
        }),
        WorkflowEventKind::EndHookNotStarted => end_hook_not_started(event, body, run, trailer),
        WorkflowEventKind::SignalConsumed => signal_consumed(
            event,
            body,
            run,
            facts,
            require_trailer_step(event, body.len(), step)?,
        ),
    }
}

/// The version number that a version move event moved to (or was refused to):
/// the registry row of the second version id of its body.
fn version_of(
    event: &PackedEvent,
    body: &[u8],
    facts: &DecodeFacts,
) -> Result<u16, EventDecodeError> {
    let id = i32_at(body, 4).ok_or(EventDecodeError::DataShape {
        kind: event.kind,
        expected: "at least 8 bytes: from and to workflow version ids",
        bytes: body.len(),
    })?;
    facts
        .workflow_versions
        .get(&id)
        .map(|(_, version)| *version)
        .ok_or(EventDecodeError::NameNotRegistered {
            registry: "workflow version",
            id: i64::from(id),
        })
}

/// The words of a version move refusal, made from its difference code and its
/// ids (never from user text). The signal name of a buffered signal is a
/// registry name.
fn move_refusal_detail(
    event: &PackedEvent,
    body: &[u8],
    facts: &DecodeFacts,
) -> Result<String, EventDecodeError> {
    let shape = || EventDecodeError::DataShape {
        kind: event.kind,
        expected: "a refused version move: two version ids and the fact of its difference",
        bytes: body.len(),
    };
    if body.len() < 8 {
        return Err(shape());
    }
    let difference =
        MoveDifference::from_stored(event.detail, i32_at(body, 8)).ok_or_else(shape)?;
    Ok(match difference {
        MoveDifference::JournalMismatch { step_seq } => {
            format!("the code does not make the recorded call at step {step_seq}")
        }
        MoveDifference::StepInputChanged { step_seq } => {
            format!("the call at step {step_seq} has another input")
        }
        MoveDifference::EnteredEnding => {
            "the run entered ending before a wake-up replayed the move".to_owned()
        }
        MoveDifference::BufferedSignalNotAccepted { signal_name_id } => {
            let name = name_of(
                &facts.signal_names,
                "signal name",
                i64::from(signal_name_id),
            )?;
            format!("the run buffers the signal {name}, which the version does not accept")
        }
    })
}

/// The workflow run state after an event, from the stored state code of the
/// trailer.
fn state_after_of(
    event: &PackedEvent,
    body_len: usize,
    trailer: WorkflowEventTrailer,
) -> Result<WorkflowRunStateCode, EventDecodeError> {
    let stored = trailer
        .state_after
        .and_then(|code| WorkflowRunState::from_db_code(i16::from(code)))
        .ok_or(EventDecodeError::DataShape {
            kind: event.kind,
            expected: "stored workflow run state after state change",
            bytes: body_len,
        })?;
    Ok(match stored {
        WorkflowRunState::Active => WorkflowRunStateCode::Active,
        WorkflowRunState::Paused => WorkflowRunStateCode::Paused,
        WorkflowRunState::Quarantined => WorkflowRunStateCode::Quarantined,
        WorkflowRunState::Ending => WorkflowRunStateCode::Ending,
        WorkflowRunState::QuarantinedWhileEnding => WorkflowRunStateCode::QuarantinedWhileEnding,
        WorkflowRunState::QuarantinedWhilePaused => WorkflowRunStateCode::QuarantinedWhilePaused,
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => WorkflowRunStateCode::Ended,
    })
}

fn state_changed(
    event: &PackedEvent,
    body: &[u8],
    run: Uuid,
    trailer: WorkflowEventTrailer,
) -> Result<WorkflowRunEvent, EventDecodeError> {
    let cause = WorkflowStateChangeCause::from_db_code(event.detail).ok_or(
        EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "state change cause",
            code: i64::from(event.detail),
        },
    )?;
    Ok(WorkflowRunEvent::StateChanged {
        run,
        event_seq: event.number,
        cause,
        state: state_after_of(event, body.len(), trailer)?,
        command: command_facts(event, body)?,
        reason: event.reason.clone(),
    })
}

/// The end kind of a state change into a terminal state: the stored state
/// after the event is completed, failed, cancelled or expired. `None`: the
/// event is not an end. Pure.
fn ended_state_of(trailer: WorkflowEventTrailer) -> Option<RunEndKind> {
    let stored = trailer
        .state_after
        .and_then(|code| WorkflowRunState::from_db_code(i16::from(code)))?;
    match stored {
        WorkflowRunState::Completed => Some(RunEndKind::Completed),
        WorkflowRunState::Failed => Some(RunEndKind::Failed),
        WorkflowRunState::Cancelled => Some(RunEndKind::Cancelled),
        WorkflowRunState::Expired => Some(RunEndKind::DeadlinePassed),
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => None,
    }
}

/// Converts a stored `WorkflowStateChangeCause` on an ended run to its typed
/// public `WorkflowRunEndCause`. Pure.
pub fn workflow_end_cause_of_stored(
    end: RunEndKind,
    stored: WorkflowStateChangeCause,
) -> Option<WorkflowRunEndCause> {
    match (end, ending_event_cause(stored)?) {
        (RunEndKind::Completed, EndingEventCause::RunsOwnEnd) => Some(WorkflowRunEndCause::NoCause),
        (RunEndKind::Failed, EndingEventCause::FailCommand(issuer)) => {
            Some(WorkflowRunEndCause::WorkflowFailure(issuer.failure_cause()))
        }
        (RunEndKind::Cancelled, EndingEventCause::Cancel(cause)) => {
            Some(WorkflowRunEndCause::Cancel(cause))
        }
        (RunEndKind::DeadlinePassed, EndingEventCause::Deadline(cause)) => {
            Some(WorkflowRunEndCause::Deadline(cause))
        }
        (
            RunEndKind::Completed
            | RunEndKind::Failed
            | RunEndKind::Cancelled
            | RunEndKind::DeadlinePassed,
            EndingEventCause::RunsOwnEnd
            | EndingEventCause::FailCommand(_)
            | EndingEventCause::Cancel(_)
            | EndingEventCause::Deadline(_),
        ) => None,
    }
}

/// The end of a workflow run. The body of its data is the command facts (0,
/// 16, 32 or 36 bytes), or for a failure with an error code of the run's
/// code the id of the code (4 bytes).
fn ended(
    event: &PackedEvent,
    body: &[u8],
    run: Uuid,
    end: RunEndKind,
    facts: &DecodeFacts,
) -> Result<WorkflowRunEvent, EventDecodeError> {
    let stored = WorkflowStateChangeCause::from_db_code(event.detail).ok_or(
        EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "state change cause",
            code: i64::from(event.detail),
        },
    )?;
    if stored == WorkflowStateChangeCause::Ended {
        return Err(EventDecodeError::EndEventHoldsEndedCause {
            event_seq: event.number,
        });
    }
    let (cause, command) = match (end, body.len()) {
        (RunEndKind::Failed, 4) => {
            let id = i32_at(body, 0).ok_or(EventDecodeError::DataShape {
                kind: event.kind,
                expected: "the id of the error code of a failed run",
                bytes: body.len(),
            })?;
            let text = name_of(&facts.error_codes, "error code", i64::from(id))?;
            (failed_end_cause_of_code(&text)?, None)
        }
        (RunEndKind::Completed, _) => (WorkflowRunEndCause::NoCause, command_facts(event, body)?),
        (RunEndKind::Failed | RunEndKind::Cancelled | RunEndKind::DeadlinePassed, _) => {
            let cause = workflow_end_cause_of_stored(end, stored).ok_or(
                EventDecodeError::CodeNotInCatalog {
                    kind: event.kind,
                    field: "workflow end cause",
                    code: i64::from(event.detail),
                },
            )?;
            (cause, command_facts(event, body)?)
        }
    };
    Ok(WorkflowRunEvent::Ended {
        run,
        event_seq: event.number,
        end,
        cause,
        command,
        reason: event.reason.clone(),
    })
}

/// The cause of a failed run that ended with the error code `text`: a code
/// that Perennial wrote for a task or a run, a cause that the engine gives a
/// failed run, or else a code that the run's own code declared. Pure.
pub fn failed_end_cause_of_code(text: &str) -> Result<WorkflowRunEndCause, EventDecodeError> {
    Ok(
        match (
            BuiltInCode::from_str_code(text),
            WorkflowFailureCause::from_str_code(text),
        ) {
            (Some(code), None) => WorkflowRunEndCause::BuiltIn(code),
            (None, Some(cause)) => WorkflowRunEndCause::WorkflowFailure(cause),
            (None, None) => WorkflowRunEndCause::DeclaredError(declared_error_of(text)?),
            (Some(code), Some(cause)) => panic!(
            "the code {text:?} is both the built-in code {code:?} and the workflow failure cause \
             {cause:?}: the catalog keeps each code once"
        ),
        },
    )
}

/// The declared error of a registered code text that is no code of the
/// engine. The stored catalog of error codes holds only error code texts, so
/// a refusal here is a stored code that its check did not hold. Pure.
fn declared_error_of(text: &str) -> Result<DeclaredErrorCode, EventDecodeError> {
    ErrorCodeText::parse(text)
        .map(|code| DeclaredErrorCode { code })
        .map_err(|refusal| EventDecodeError::ErrorCodeRefused {
            bytes: text.len(),
            refusal,
        })
}

/// The id of the error code that the end event of a failed workflow run
/// packs (the 4 bytes of the body). Pure.
fn ended_error_code_id(event: &PackedEvent) -> Option<i32> {
    let is_state_change = event.code == WorkflowEventKind::StateChange.to_db_code();
    let (body, trailer) = split_workflow_event_data(&event.data)?;
    let failed = matches!(ended_state_of(trailer), Some(RunEndKind::Failed));
    let id = i32_at(body, 0).filter(|_| body.len() == 4);
    id.filter(|_| is_state_change && failed)
}

fn quarantined(event: &PackedEvent, run: Uuid) -> Result<WorkflowRunEvent, EventDecodeError> {
    let reason =
        QuarantineReason::from_db_code(event.detail).ok_or(EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "quarantine reason",
            code: i64::from(event.detail),
        })?;
    Ok(WorkflowRunEvent::Quarantined {
        run,
        quarantine_seq: event.number,
        reason,
        since: event.at,
    })
}

fn end_hook_not_started(
    event: &PackedEvent,
    body: &[u8],
    run: Uuid,
    trailer: WorkflowEventTrailer,
) -> Result<WorkflowRunEvent, EventDecodeError> {
    let cause = HookNotStartedCause::from_db_code(event.detail).ok_or(
        EventDecodeError::CodeNotInCatalog {
            kind: event.kind,
            field: "end hook cause",
            code: i64::from(event.detail),
        },
    )?;
    let hook = <[u8; 2]>::try_from(body)
        .ok()
        .and_then(|bytes| u16::try_from(i16::from_be_bytes(bytes)).ok())
        .ok_or(EventDecodeError::DataShape {
            kind: event.kind,
            expected: "2 bytes: non-negative hook index",
            bytes: body.len(),
        })?;
    Ok(WorkflowRunEvent::EndHookNotStarted {
        run,
        step: trailer
            .step
            .and_then(|step| u32::try_from(step).ok().filter(|&s| s >= 1)),
        hook,
        cause,
    })
}

/// Bytes of the data of a signal consumed event: name id 4, dedup digest 16,
/// signal seq 8.
const SIGNAL_CONSUMED_DATA_BYTES: usize = 28;

fn signal_consumed(
    event: &PackedEvent,
    body: &[u8],
    run: Uuid,
    facts: &DecodeFacts,
    step: u32,
) -> Result<WorkflowRunEvent, EventDecodeError> {
    let data = <[u8; SIGNAL_CONSUMED_DATA_BYTES]>::try_from(body).map_err(|_| {
        EventDecodeError::DataShape {
            kind: event.kind,
            expected: "28 bytes: signal name id, dedup digest, signal seq",
            bytes: body.len(),
        }
    })?;
    let mut name_bytes = [0_u8; 4];
    name_bytes.copy_from_slice(&data[..4]);
    let mut seq_bytes = [0_u8; 8];
    seq_bytes.copy_from_slice(&data[20..]);
    let name_id = i32::from_be_bytes(name_bytes);
    let signal_seq = i64::from_be_bytes(seq_bytes);
    let signal =
        facts
            .signal_names
            .get(&name_id)
            .cloned()
            .ok_or(EventDecodeError::NameNotRegistered {
                registry: "signal name",
                id: i64::from(name_id),
            })?;
    Ok(WorkflowRunEvent::SignalConsumed {
        run,
        signal,
        signal_seq,
        step,
    })
}

/// Whether `text` is the reserved signal name of the end request.
pub(crate) fn is_end_request_signal(text: &str) -> bool {
    text == END_REQUEST_SIGNAL
}

#[cfg(test)]
mod decode_allocation_tests {
    use chrono::Utc;

    use super::*;

    #[test]
    fn decode_workflow_event_makes_zero_packed_event_or_body_clones() {
        // StateChange -> Paused (empty body + 6-byte trailer: no step, state_after = Paused).
        let state_code = u8::try_from(WorkflowRunState::Paused.to_db_code()).expect("u8");
        let data = vec![0, 0, 0, 0, 0, state_code];
        let event = PackedEvent {
            kind: FeedEventKind::WorkflowRunEvent,
            at: Utc::now(),
            subject: Some(Uuid::from_u128(1)),
            other: None,
            code: WorkflowEventKind::StateChange.to_db_code(),
            detail: WorkflowStateChangeCause::PausedByOperator.to_db_code(),
            number: 1,
            reason: None,
            data,
        };
        let facts = DecodeFacts::default();
        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        for _ in 0..100 {
            let decoded = decode_workflow_event(&event, &facts).expect("decodes");
            assert!(matches!(
                decoded,
                FeedEvent::WorkflowRun(WorkflowRunEvent::StateChanged { .. })
            ));
        }
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(
            after - before,
            0,
            "decode_workflow_event allocated {} heap blocks across 100 events (expected 0)",
            after - before
        );
    }
}
