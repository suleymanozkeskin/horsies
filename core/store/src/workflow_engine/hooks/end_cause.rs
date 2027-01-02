//! Why a hook's subject ended as it did: the cause that the end hook input
//! names beside the end kind.
//!
//! A run's cause comes from its ending event: the state change event (kind 1)
//! whose code names an end (the move into ending, or an end that wrote its
//! cause on the end event itself). A run with no such event ended directly
//! with the event 'ended'. A task step's cause comes from its task run end:
//! the outcome, the path that ended it (`ended_by`) and its error code. A
//! child step's cause is the cause of its child run's end. The functions here
//! are pure except [`read_run_ending_event_in`] and [`read_run_ending_events_in`],
//! which read only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};
use perennial_core_model::catalog::{
    AttemptEndedBy, CancelCause, DeadlineCause, RunEndKind, WorkflowEventKind,
    WorkflowFailureCause, WorkflowStateChangeCause,
};
use perennial_core_model::compiled_once::compiled_once;

/// Who gave the fail command that failed a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailCommandIssuer {
    /// An operator's fail (`FAILED_BY_OPERATOR`).
    Operator,
    /// A run's fail: a recorded command or a task body's app (`FAILED_BY_RUN`).
    Run,
}

impl FailCommandIssuer {
    /// The workflow failure cause that the API names for this fail.
    pub const fn failure_cause(self) -> WorkflowFailureCause {
        match self {
            Self::Operator => WorkflowFailureCause::FailedByOperator,
            Self::Run => WorkflowFailureCause::FailedByRun,
        }
    }
}

/// Why a run, or the work of a step, ended as it did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedEndCause {
    /// It completed: no cause.
    NoCause,
    /// It failed with its stored error, whose code names the cause (a built-in
    /// code, `END_JOIN_NOT_MET` of a graph, or a declared error).
    StoredError,
    /// A run failed by a fail command, with the command's reason.
    FailedByCommand {
        issuer: FailCommandIssuer,
        reason: String,
    },
    /// It ended cancelled for this cause.
    Cancel(CancelCause),
    /// Its deadline passed where this cause says it waited.
    Deadline(DeadlineCause),
}

/// Why a step ended: its work ended, or its run left its child running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedStepEndCause {
    /// The step's task run or child run ended for this cause.
    WorkEnded(ResolvedEndCause),
    /// The run ended and left its child run, which goes on running.
    ChildKeptRunning,
}

/// What a run's ending event says about its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndingEventCause {
    /// The run's own code ended it: a durable return or the graph end rule.
    RunsOwnEnd,
    /// A fail command.
    FailCommand(FailCommandIssuer),
    /// A cause of a cancelled end.
    Cancel(CancelCause),
    /// A cause of an expired end.
    Deadline(DeadlineCause),
}

/// The ending event of an ended run, as the resolve read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunEndingEvent {
    /// The newest state change event whose code names an end, with the
    /// command's reason when a command wrote it.
    Recorded {
        cause: EndingEventCause,
        reason: Option<String>,
    },
    /// No state change event names an end: the run ended directly, with the
    /// event 'ended' only.
    DirectEnd,
}

/// What a state change cause says about an end; `None` for a cause that
/// ends nothing (a pause, a resume, an unblock, and 'ended' itself).
pub const fn ending_event_cause(cause: WorkflowStateChangeCause) -> Option<EndingEventCause> {
    use EndingEventCause as E;
    use WorkflowStateChangeCause as S;
    match cause {
        S::PausedByOperator
        | S::PausedByParent
        | S::PausedByRun
        | S::ResumedByOperator
        | S::ResumedByParent
        | S::ResumedByRun
        | S::UnblockedByOperator
        | S::UnblockedByRun
        | S::QuarantineLiftedByOperatorCancel
        | S::QuarantineLiftedByRunCancel
        | S::Ended => None,
        S::EndingByReturn => Some(E::RunsOwnEnd),
        S::EndingByOperatorFail => Some(E::FailCommand(FailCommandIssuer::Operator)),
        S::EndingByRunFail => Some(E::FailCommand(FailCommandIssuer::Run)),
        S::EndingByOperatorCancel => Some(E::Cancel(CancelCause::CancelledByOperator)),
        S::EndingByParentCancel => Some(E::Cancel(CancelCause::CancelledByParent)),
        S::EndingByRunCancel => Some(E::Cancel(CancelCause::CancelledByRun)),
        S::EndingByCodeAfterEndRequest => Some(E::Cancel(CancelCause::EndRequestAcceptedByCode)),
        S::EndingByEndWindow => Some(E::Cancel(CancelCause::EndWindowPassed)),
        S::EndingByEndWindowWhileQueuePaused => {
            Some(E::Cancel(CancelCause::EndWindowPassedWhileQueuePaused))
        }
        S::EndingByEndWindowWaitingForLimitPlace => {
            Some(E::Cancel(CancelCause::EndWindowPassedWaitingForLimitPlace))
        }
        S::RefusedByRunLimit => Some(E::Cancel(CancelCause::RefusedByRunLimit)),
        S::EndingByDeadline => Some(E::Deadline(DeadlineCause::WorkflowRunDeadlinePassed)),
        S::EndingByDeadlineWhileQueuePaused => Some(E::Deadline(
            DeadlineCause::WorkflowRunDeadlinePassedWhileQueuePaused,
        )),
        S::EndingByDeadlineWaitingForLimitPlace => Some(E::Deadline(
            DeadlineCause::WorkflowRunDeadlinePassedWaitingForLimitPlace,
        )),
    }
}

/// The stored codes of the state change causes that name an end.
fn ending_cause_codes() -> Vec<i16> {
    WorkflowStateChangeCause::ALL
        .iter()
        .filter(|cause| ending_event_cause(**cause).is_some())
        .map(|cause| cause.to_db_code())
        .collect()
}

/// The cause of the end of `run`, which ended `end` with `event`. Pure.
///
/// Errors: a pair that no end path writes; a fail command with no reason.
pub fn run_end_cause(
    run: Uuid,
    end: RunEndKind,
    event: RunEndingEvent,
) -> Result<ResolvedEndCause, ContractBreach> {
    use EndingEventCause as E;
    let subject = || format!("workflow run {run}");
    let (cause, reason) = match event {
        // The design's direct cancelled end: the code accepted an end request.
        RunEndingEvent::DirectEnd if end == RunEndKind::Cancelled => {
            (E::Cancel(CancelCause::EndRequestAcceptedByCode), None)
        }
        RunEndingEvent::DirectEnd => (E::RunsOwnEnd, None),
        RunEndingEvent::Recorded { cause, reason } => (cause, reason),
    };
    match (end, cause) {
        (RunEndKind::Completed, E::RunsOwnEnd) => Ok(ResolvedEndCause::NoCause),
        (RunEndKind::Failed, E::RunsOwnEnd) => Ok(ResolvedEndCause::StoredError),
        (RunEndKind::Failed, E::FailCommand(issuer)) => match reason {
            Some(reason) => Ok(ResolvedEndCause::FailedByCommand { issuer, reason }),
            None => Err(ContractBreach::fact_missing(
                subject(),
                "reason in the event of the command that failed it",
            )),
        },
        (RunEndKind::Cancelled, E::Cancel(cancel)) => Ok(ResolvedEndCause::Cancel(cancel)),
        (RunEndKind::DeadlinePassed, E::Deadline(deadline)) => {
            Ok(ResolvedEndCause::Deadline(deadline))
        }
        (
            RunEndKind::Completed
            | RunEndKind::Failed
            | RunEndKind::Cancelled
            | RunEndKind::DeadlinePassed,
            E::RunsOwnEnd | E::FailCommand(_) | E::Cancel(_) | E::Deadline(_),
        ) => Err(ContractBreach::impossible(
            subject(),
            format!(
                "it ended {} with the ending cause {cause:?}, which no end path writes",
                end.as_str()
            ),
        )),
    }
}

/// The cause of the end of the step task run `task_run`, from its task run
/// end: its `outcome`, the path that ended it and its error code (set for
/// every end but a completed one). A cancelled end names its stopper, and an
/// expired end names where it waited, as their writers keep them. Pure.
///
/// Errors: a cancelled end that names no stopper; an expired end whose code is
/// no deadline cause.
pub fn task_run_end_cause(
    task_run: Uuid,
    outcome: RunEndKind,
    ended_by: AttemptEndedBy,
    error_code: Option<&str>,
) -> Result<ResolvedEndCause, ContractBreach> {
    match outcome {
        RunEndKind::Completed => Ok(ResolvedEndCause::NoCause),
        RunEndKind::Failed => Ok(ResolvedEndCause::StoredError),
        RunEndKind::Cancelled => {
            stopper_cancel_cause(task_run, ended_by).map(ResolvedEndCause::Cancel)
        }
        RunEndKind::DeadlinePassed => error_code
            .and_then(DeadlineCause::from_str_code)
            .map(ResolvedEndCause::Deadline)
            .ok_or_else(|| {
                ContractBreach::impossible(
                    format!("task run {task_run}"),
                    format!("it expired with the error code {error_code:?}, no deadline cause"),
                )
            }),
    }
}

/// The cancel cause of a task run that `ended_by` cancelled. `None`: `ended_by`
/// is a path that writes no cancelled end (the worker, recovery or the
/// deadline expiry). Pure.
pub fn cancel_cause_of_stopper(ended_by: AttemptEndedBy) -> Option<CancelCause> {
    match ended_by {
        AttemptEndedBy::TaskRunCancel => Some(CancelCause::TaskRunCancelledByOperator),
        AttemptEndedBy::WorkflowRunEnding => Some(CancelCause::CancelledByWorkflowEnding),
        AttemptEndedBy::StoppedByWorkflowCode => Some(CancelCause::StoppedByWorkflowCode),
        AttemptEndedBy::TaskRunCancelByRun => Some(CancelCause::CancelledByRun),
        AttemptEndedBy::RefusedByRunLimit => Some(CancelCause::RefusedByRunLimit),
        AttemptEndedBy::Worker
        | AttemptEndedBy::Recovery
        | AttemptEndedBy::DeadlineExpiry
        | AttemptEndedBy::TaskRunRecordUnreadable
        | AttemptEndedBy::TaskRunBeginRefused => None,
    }
}

/// The cancel cause of a task run that `ended_by` cancelled. Pure.
///
/// Errors: `ended_by` writes no cancelled end.
fn stopper_cancel_cause(
    task_run: Uuid,
    ended_by: AttemptEndedBy,
) -> Result<CancelCause, ContractBreach> {
    cancel_cause_of_stopper(ended_by).ok_or_else(|| {
        ContractBreach::impossible(
            format!("task run {task_run}"),
            format!(
                "it ended cancelled by {}, which writes no cancelled end",
                ended_by.as_str()
            ),
        )
    })
}

/// Reads the ending event of the ended run `run` from its events leaf
/// `events_leaf` ([`read_run_ending_events_in`] for one run). Reads only.
#[compiled_once]
pub(crate) async fn read_run_ending_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    events_leaf: &str,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<RunEndingEvent, BrokerError> {
    let runs = [run.workflow_run_id];
    let class = run.retention_class_id;
    let mut events =
        read_run_ending_events_in(tx, log, events_leaf, class, &runs, deadline).await?;
    Ok(events
        .remove(&run.workflow_run_id)
        .unwrap_or(RunEndingEvent::DirectEnd))
}

/// Reads the ending events of the ended runs `runs` of the retention class
/// `retention_class_id`, whose events are in `events_leaf`, in one statement: for
/// each run one backward walk of its events by primary key, to the newest state
/// change whose code names an end. The walk reads the events that the run wrote
/// after that one (its ending cleanup), at most. A run that is not in the answer
/// ended directly ([`RunEndingEvent::DirectEnd`]). Reads only.
///
/// Errors: a failed statement; an event whose code names no end.
#[compiled_once]
pub async fn read_run_ending_events_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    events_leaf: &str,
    retention_class_id: i16,
    runs: &[Uuid],
    deadline: WorkDeadline,
) -> Result<BTreeMap<Uuid, RunEndingEvent>, BrokerError> {
    let sql = format!(
        "SELECT r.id, e.code, e.operator_reason \
         FROM pg_catalog.unnest($1::uuid[]) AS r(id) \
         CROSS JOIN LATERAL ( \
             SELECT ev.code, ev.operator_reason \
             FROM perennial.{events_leaf} AS ev \
             WHERE ev.workflow_run_id = r.id AND ev.retention_class_id = $2 AND ev.kind = $3 \
               AND ev.code = ANY($4::int2[]) \
             ORDER BY ev.seq DESC LIMIT 1 \
         ) AS e"
    );
    let runs = runs.to_vec();
    let kind = WorkflowEventKind::StateChange.to_db_code();
    let codes = ending_cause_codes();
    let rows = query_unnamed_in(
        tx,
        log,
        ENDING_EVENT_STATEMENT,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2Array,
        ],
        &[&runs, &retention_class_id, &kind, &codes],
        deadline,
    )
    .await?;
    rows.iter().map(ending_event_of).collect()
}

/// The name of the read of the ending events in logs and decode errors.
const ENDING_EVENT_STATEMENT: &str = "end_hooks_resolve_ending_event";

/// The run and the ending event of a row of [`read_run_ending_events_in`]. Pure.
///
/// Errors: a column that does not decode; a code that names no end.
fn ending_event_of(row: &tokio_postgres::Row) -> Result<(Uuid, RunEndingEvent), BrokerError> {
    let run: Uuid = event_column(row, "id")?;
    let code: i16 = event_column(row, "code")?;
    let reason: Option<String> = event_column(row, "operator_reason")?;
    let cause = WorkflowStateChangeCause::from_db_code(code)
        .and_then(ending_event_cause)
        .ok_or_else(|| {
            ContractBreach::impossible(
                format!("the ending event of workflow run {run}"),
                format!("it has the state change code {code}, which names no end"),
            )
        })?;
    Ok((run, RunEndingEvent::Recorded { cause, reason }))
}

/// One column of the ending event row: the statement names its type.
fn event_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row tokio_postgres::Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: ENDING_EVENT_STATEMENT,
        column,
        cause,
    })
}
