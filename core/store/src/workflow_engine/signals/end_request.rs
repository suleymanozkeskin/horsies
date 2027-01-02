//! The end request command: it asks the code of a durable function run to end
//! its run. One transaction under the run row and lock X(R): the command id
//! probe, the compare-and-swap that writes the end window, the end request
//! signal through the send path, the operator command row (kind 11) and the
//! wake. A graph run refuses it with nothing written and no lock taken: the
//! run's form, read with no lock, never changes, so the refusal waits for no
//! writer of the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_in, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::pools::OpenPools;
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::history::identity::uuid7::is_client_uuid7;
use crate::workflow_engine::engine_clock::read_run_locked_clock_in;
use crate::workflow_engine::expected_run::ExpectedWorkflowRun;
use crate::workflow_engine::signals::apply::{
    apply_signal_with_target_in_tx, wait_for_replication, LockedSignalTarget, SignalApplyOutcome,
};
use crate::workflow_engine::signals::target_run::{
    lock_run_exclusive_in, read_target_run_facts_in, workflow_run_leaves_in, EndWindow, RunRowLock,
    TargetRunFacts, WorkflowRunLeaves,
};
use crate::workflow_engine::signals::{
    end_request_dedup_digest, poke_notices, signal_payload_digest, PreparedMatchKey,
    PreparedSignal, SignalNameKind, SignalRefusal, SignalSendError, SignalSender,
    SignalTargetKnowledge,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::{MAX_CLIENT_CLOCK_SKEW_SECS, OPERATOR_REASON_MAXIMUM};
use perennial_core_model::core::value_codec::ValueCodec;

/// `perennial_operator_commands.kind` of an end request.
const END_REQUEST_COMMAND_KIND: i16 = 11;
/// `perennial_sweep_marks.record_kind` of operator commands.
const OPERATOR_COMMAND_SWEEP_MARK: i16 = 2;

static PROBE_COMMAND_ID: TypedStatement = TypedStatement::new(
    "end_request_probe_command_id",
    "SELECT c.command_id, c.kind, c.subject_id, \
            CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
                 THEN m.deleted_below ELSE NULL END AS deleted_below, \
            coalesce(perennial.perennial_uuid_time($1) - ($2::bigint::float8 * interval '1 second') \
                     < m.deleted_below, false) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_operator_commands c ON c.command_id = $1 \
     LEFT JOIN perennial.perennial_sweep_marks m ON m.record_kind = $3",
    &[
        ParameterType::Uuid,
        ParameterType::Int8,
        ParameterType::Int2,
    ],
);

static INSERT_END_REQUEST_COMMAND: TypedStatement = TypedStatement::new(
    "end_request_insert_operator_command",
    "INSERT INTO perennial.perennial_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
         issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) VALUES ($1, $2, $3, $4, NULL, $5, $6, 1::smallint, NULL, $7)",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Text,
    ],
);

static SET_LIMIT_WAITER_DEADLINE: TypedStatement = TypedStatement::new(
    "end_request_set_limit_waiter_deadline",
    "UPDATE perennial.perennial_wake_up_queue \
     SET deadline = least(coalesce(deadline, $2), $2) \
     WHERE workflow_run_id = $1 AND state = 6",
    &[ParameterType::Uuid, ParameterType::Timestamptz],
);

/// Who issues an end request: the issuer of every command on a run.
use crate::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;

/// One end request command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndRequestCommand {
    pub target: WorkflowRunLocation,
    /// The end window: above 0, no maximum.
    pub window: Duration,
    /// A client-made UUIDv7, or the engine-made id of a recorded command.
    pub command_id: Uuid,
    /// 1 to 1,024 bytes.
    pub operator_reason: String,
    pub issuer: EndRequestIssuer,
}

/// The answer of an end request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EndRequestAnswer {
    /// This command set the end window and sent the end request signal.
    Recorded { window_ends_at: DateTime<Utc> },
    /// The run had an end request already; nothing was written (the earlier window stays).
    AlreadyRequested { window_ends_at: DateTime<Utc> },
    /// A repeat of this command id found its own row.
    AlreadyApplied { window_ends_at: DateTime<Utc> },
}

/// An end request that the run refuses; nothing is written.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EndRequestRefusal {
    /// The run is a run of the graph `found`. An end request names a run of a
    /// durable function (a graph's graceful stop is a cancel).
    RunOfAnotherDefinition {
        found: perennial_core_model::refusal::RegisteredName,
    },
    /// The run is paused, quarantined or ending.
    NotAllowedInState { state: WorkflowRunState },
    /// The run has ended.
    RunAlreadyEnded {
        state: WorkflowRunState,
        ended_at: DateTime<Utc>,
    },
    /// A run's recorded command named the run itself.
    CommandOnOwnRun,
    /// No row of this command id, and the sweep may have deleted it.
    RequestRecordLostToRetention {
        deleted_below: Option<DateTime<Utc>>,
    },
}

/// An end request command that the client boundary refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndRequestValidationError {
    #[error("end window must be above 0")]
    WindowNotPositive,
    #[error("end window of {window:?} passes the representable time")]
    WindowNotRepresentable { window: Duration },
    #[error("operator reason of {bytes} bytes is outside 1..={OPERATOR_REASON_MAXIMUM}")]
    ReasonLength { bytes: usize },
    #[error("command id {command_id} is not a client UUIDv7")]
    CommandIdNotUuid7 { command_id: Uuid },
}

/// Why an end request did not answer.
#[derive(Debug, thiserror::Error)]
pub enum EndRequestError {
    #[error("end request refused: {0:?}")]
    Refused(EndRequestRefusal),
    #[error("end request target is absent: {0:?}")]
    Absent(WorkflowAbsenceReason),
    #[error(transparent)]
    Invalid(#[from] EndRequestValidationError),
    #[error("command id {command_id} names kind {stored_kind} of subject {stored_subject:?}")]
    CommandIdReused {
        command_id: Uuid,
        stored_kind: i16,
        stored_subject: Option<Uuid>,
    },
    #[error("the reserved end request signal is not registered for workflow {workflow_name}")]
    ReservedSignalNotRegistered { workflow_name: String },
    #[error("the end request signal was refused by the send path: {0:?}")]
    SignalRefused(SignalRefusal),
    #[error(transparent)]
    Signal(SignalSendError),
    #[error("commit reply for `{statement}` was lost; repeat with the same command id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<perennial_core_db::db::row_decode::RowDecodeError> for EndRequestError {
    fn from(error: perennial_core_db::db::row_decode::RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

impl From<StatementFailure> for EndRequestError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::from(failure))
    }
}

impl From<ContractBreach> for EndRequestError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(BrokerError::from(breach))
    }
}

impl From<SignalSendError> for EndRequestError {
    /// A broker error keeps its own cause, so a caller still sees whether a
    /// failed statement may clear. Every other variant is an answer of the
    /// send path that the write of an end request signal does not expect.
    fn from(error: SignalSendError) -> Self {
        match error {
            SignalSendError::Broker(broker) => Self::Broker(broker),
            other @ (SignalSendError::Refused(_)
            | SignalSendError::Absent(_)
            | SignalSendError::NotEncodable(_)
            | SignalSendError::ClusterSettingsNotRegistered
            | SignalSendError::OutcomeUnknown { .. }) => Self::Signal(other),
        }
    }
}

/// The received end request, as a wait answers it: who asked, when, and the
/// time at which the engine ends the run cancelled when the code has not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndRequested {
    pub requested_at: DateTime<Utc>,
    pub window_ends_at: DateTime<Utc>,
    pub command_id: Uuid,
    pub reason: String,
}

impl EndRequested {
    /// The cancelled end that the code returns after it took the end request.
    pub fn end_run_cancelled(&self) -> EndRunCancelled {
        EndRunCancelled {
            command_id: self.command_id,
        }
    }
}

/// The return value that ends a durable function run cancelled by its code,
/// after a wait took the run's end request. A body makes one with
/// [`EndRequested::end_run_cancelled`]; a client bridge that carries the
/// command id of the taken request across its host boundary makes one with
/// [`EndRunCancelled::of_command_id`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndRunCancelled {
    command_id: Uuid,
}

impl EndRunCancelled {
    /// The cancelled end of a body that returned the command id of the end
    /// request that a wait took. No time or reason is carried: this value
    /// holds only the accepted command id.
    pub fn of_command_id(command_id: Uuid) -> Self {
        Self { command_id }
    }

    /// The command id of the end request that the code accepted.
    pub fn command_id(&self) -> Uuid {
        self.command_id
    }
}

/// The canonical plain payload of the end request signal.
#[derive(Debug, Serialize, Deserialize)]
struct EndRequestPayload {
    command_id: Uuid,
    reason: String,
    requested_at_micros: i64,
    window_ends_at_micros: i64,
}

fn encode_end_request_payload(requested: &EndRequested) -> Result<Vec<u8>, ContractBreach> {
    let payload = EndRequestPayload {
        command_id: requested.command_id,
        reason: requested.reason.clone(),
        requested_at_micros: requested.requested_at.timestamp_micros(),
        window_ends_at_micros: requested.window_ends_at.timestamp_micros(),
    };
    serde_json::to_vec(&payload).map_err(|cause| {
        let payload = format!("the payload of the end request {}", requested.command_id);
        ContractBreach::does_not_encode(payload, cause)
    })
}

/// Decodes the plain payload of an end request signal.
pub fn decode_end_request_payload(plain: &[u8]) -> Result<EndRequested, String> {
    let payload: EndRequestPayload =
        serde_json::from_slice(plain).map_err(|err| format!("end request payload: {err}"))?;
    let at = |micros: i64| {
        DateTime::<Utc>::from_timestamp_micros(micros)
            .ok_or_else(|| format!("end request time {micros} is out of range"))
    };
    Ok(EndRequested {
        requested_at: at(payload.requested_at_micros)?,
        window_ends_at: at(payload.window_ends_at_micros)?,
        command_id: payload.command_id,
        reason: payload.reason,
    })
}

/// Checks the window and the reason of an end request, whoever requests it.
/// Pure.
pub fn check_end_request_arguments(
    window: Duration,
    reason: &str,
) -> Result<(), EndRequestValidationError> {
    if window.is_zero() {
        return Err(EndRequestValidationError::WindowNotPositive);
    }
    if chrono::Duration::from_std(window).is_err() {
        return Err(EndRequestValidationError::WindowNotRepresentable { window });
    }
    let bytes = reason.len();
    match (1..=OPERATOR_REASON_MAXIMUM).contains(&bytes) {
        true => Ok(()),
        false => Err(EndRequestValidationError::ReasonLength { bytes }),
    }
}

/// Validates an end request command. Pure.
pub fn validate_end_request(command: &EndRequestCommand) -> Result<(), EndRequestValidationError> {
    check_end_request_arguments(command.window, &command.operator_reason)?;
    let needs_client_id = match command.issuer {
        EndRequestIssuer::Operator | EndRequestIssuer::TaskRun { .. } => true,
        EndRequestIssuer::DurableRun { .. } => false,
    };
    if needs_client_id && !is_client_uuid7(command.command_id) {
        return Err(EndRequestValidationError::CommandIdNotUuid7 {
            command_id: command.command_id,
        });
    }
    Ok(())
}

/// Requests the end of a durable function run, in one synchronous transaction.
pub async fn request_end(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    command: &EndRequestCommand,
) -> Result<EndRequestAnswer, EndRequestError> {
    validate_end_request(command)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PROBE_COMMAND_ID, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let outcome = request_end_locked_in_tx(&mut tx, log, codec, command, deadline).await?;
    match outcome {
        EndRequestOutcome::Recorded { window_ends_at } => {
            commit_end_request(tx, deadline).await?;
            poke_notices(notice_pump);
            Ok(EndRequestAnswer::Recorded { window_ends_at })
        }
        EndRequestOutcome::NothingWritten(answer) => {
            roll_back(tx, deadline).await?;
            wait_for_replication(&mut conn, log, deadline).await?;
            answer
        }
    }
}

async fn commit_end_request(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), EndRequestError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(EndRequestError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(EndRequestError::from(failure)),
        },
    }
}

/// What the locked end request did.
#[derive(Debug)]
pub enum EndRequestOutcome {
    /// Written: the caller commits.
    Recorded { window_ends_at: DateTime<Utc> },
    /// Nothing written: the caller rolls back and gives this answer.
    NothingWritten(Result<EndRequestAnswer, EndRequestError>),
}

/// The end request body: the run row lock, lock X(R), the probe, the CAS, the
/// signal, the command row. The caller owns the transaction.
#[compiled_once]
pub async fn request_end_locked_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &EndRequestCommand,
    deadline: WorkDeadline,
) -> Result<EndRequestOutcome, EndRequestError> {
    let refuse = |refusal| {
        Ok(EndRequestOutcome::NothingWritten(Err(
            EndRequestError::Refused(refusal),
        )))
    };
    let (leaves, facts) = match read_and_lock_target(tx, log, command.target, deadline).await? {
        LockedTarget::Found(locked) => {
            let LockedRun { leaves, facts } = *locked;
            (leaves, facts)
        }
        LockedTarget::FormRefuses(refusal) => return refuse(refusal),
        LockedTarget::Absent(reason) => {
            return Ok(EndRequestOutcome::NothingWritten(Err(
                EndRequestError::Absent(reason),
            )));
        }
    };
    match probe_command_id(tx, log, command, deadline).await? {
        CommandProbe::NotRecorded => {}
        CommandProbe::AlreadyApplied => {
            return Ok(EndRequestOutcome::NothingWritten(already_applied_answer(
                command, &facts,
            )));
        }
        CommandProbe::LostToRetention { deleted_below } => {
            return refuse(EndRequestRefusal::RequestRecordLostToRetention { deleted_below });
        }
    }
    match static_refusal(command, &facts)? {
        Some(StaticRefusal::Refusal(refusal)) => return refuse(refusal),
        Some(StaticRefusal::RunEnded { state }) => {
            let ended_at = read_ended_at(tx, log, &leaves, command.target, deadline).await?;
            return refuse(EndRequestRefusal::RunAlreadyEnded { state, ended_at });
        }
        None => {}
    }
    if let EndWindow::EndsAt(window_ends_at) = facts.end_window {
        return Ok(EndRequestOutcome::NothingWritten(Ok(
            EndRequestAnswer::AlreadyRequested { window_ends_at },
        )));
    }
    let mut facts = facts;
    let requested = write_end_window(tx, log, &leaves, command, deadline).await?;
    facts.end_window = EndWindow::EndsAt(requested.window_ends_at);
    let target = LockedSignalTarget {
        location: command.target,
        leaves: &leaves,
        facts: &facts,
    };
    send_end_request_signal(tx, log, codec, command, target, &requested, deadline).await?;
    insert_command_row(tx, log, command, requested.requested_at, deadline).await?;
    let limit_waiter = SET_LIMIT_WAITER_DEADLINE
        .bind()
        .value(&command.target.workflow_run_id)
        .value(&requested.window_ends_at)
        .finish();
    let _waiting_entries = query_in(tx, log, &limit_waiter, deadline).await?;
    Ok(EndRequestOutcome::Recorded {
        window_ends_at: requested.window_ends_at,
    })
}

fn already_applied_answer(
    command: &EndRequestCommand,
    facts: &TargetRunFacts,
) -> Result<EndRequestAnswer, EndRequestError> {
    match facts.end_window {
        EndWindow::EndsAt(window_ends_at) => {
            Ok(EndRequestAnswer::AlreadyApplied { window_ends_at })
        }
        EndWindow::NotRequested => Err(ContractBreach::fact_missing(
            format!(
                "workflow run {}, whose end request {} is applied,",
                command.target.workflow_run_id, command.command_id
            ),
            "end window",
        )
        .into()),
    }
}

/// A target whose run row is locked FOR UPDATE and whose lock X(R) is
/// held; `facts` were read under the row lock.
struct LockedRun {
    leaves: WorkflowRunLeaves,
    facts: TargetRunFacts,
}

/// What the read of the target and its locks found.
enum LockedTarget {
    Found(Box<LockedRun>),
    /// The run's form refuses an end request; read with no lock, nothing
    /// locked.
    FormRefuses(EndRequestRefusal),
    Absent(WorkflowAbsenceReason),
}

/// Reads the target's form with no lock (a graph run is refused here and
/// waits for no writer of the run), then locks the run row and takes lock
/// X(R), in the lock order of a run command.
async fn read_and_lock_target(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<LockedTarget, EndRequestError> {
    let absent_id = (location.workflow_run_id, location.retention_class_id);
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        let reason =
            classify_absent_run_in(tx, log, absent_id, LeafPresence::Missing, deadline).await?;
        return Ok(LockedTarget::Absent(reason));
    };
    let unlocked =
        read_target_run_facts_in(tx, log, &leaves, location, RunRowLock::NoRowLock, deadline)
            .await?;
    if let Some(facts) = unlocked {
        if let Some(refusal) = form_refusal(location.workflow_run_id, &facts)? {
            return Ok(LockedTarget::FormRefuses(refusal));
        }
    }
    let facts =
        read_target_run_facts_in(tx, log, &leaves, location, RunRowLock::ForUpdate, deadline)
            .await?;
    let Some(facts) = facts else {
        let reason =
            classify_absent_run_in(tx, log, absent_id, LeafPresence::Present, deadline).await?;
        return Ok(LockedTarget::Absent(reason));
    };
    lock_run_exclusive_in(tx, log, location.workflow_run_id, deadline).await?;
    Ok(LockedTarget::Found(Box::new(LockedRun { leaves, facts })))
}

/// The refusal that the form of the run `workflow_run_id` gives an end
/// request: a graph run takes none (a graph's graceful stop is a cancel).
/// Pure.
///
/// Errors: as [`TargetRunFacts::definition_name`].
fn form_refusal(
    workflow_run_id: Uuid,
    facts: &TargetRunFacts,
) -> Result<Option<EndRequestRefusal>, BrokerError> {
    match facts.form {
        WorkflowForm::Graph => {
            let found = facts.definition_name(workflow_run_id)?;
            Ok(Some(EndRequestRefusal::RunOfAnotherDefinition { found }))
        }
        WorkflowForm::DurableFunction => Ok(None),
    }
}

/// A refusal that the facts of the run decide, before the time of its end is
/// read.
enum StaticRefusal {
    Refusal(EndRequestRefusal),
    /// The run ended in `state`; its refusal also names the end time.
    RunEnded {
        state: WorkflowRunState,
    },
}

/// The refusals that the run's form, state and the issuer give. Pure.
///
/// Errors: as [`form_refusal`].
fn static_refusal(
    command: &EndRequestCommand,
    facts: &TargetRunFacts,
) -> Result<Option<StaticRefusal>, BrokerError> {
    if let EndRequestIssuer::DurableRun {
        workflow_run_id, ..
    } = command.issuer
    {
        if workflow_run_id == command.target.workflow_run_id {
            return Ok(Some(StaticRefusal::Refusal(
                EndRequestRefusal::CommandOnOwnRun,
            )));
        }
    }
    if let Some(refusal) = form_refusal(command.target.workflow_run_id, facts)? {
        return Ok(Some(StaticRefusal::Refusal(refusal)));
    }
    Ok(match facts.state {
        WorkflowRunState::Active => None,
        WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => Some(StaticRefusal::Refusal(
            EndRequestRefusal::NotAllowedInState { state: facts.state },
        )),
        WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => Some(StaticRefusal::RunEnded { state: facts.state }),
    })
}

/// The time at which the run ended. The run row is locked and its state is an
/// end state, so its end time is set.
async fn read_ended_at(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<DateTime<Utc>, EndRequestError> {
    let sql = format!(
        "SELECT ended_at FROM perennial.{} WHERE id = $1 AND retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "end_request_read_ended_at",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    let run = format!(
        "workflow run {}, which has an end state,",
        location.workflow_run_id
    );
    let row = first_row(rows).ok_or_else(|| ContractBreach::row_missing(&run, &leaves.run))?;
    let ended_at: Option<DateTime<Utc>> = row.try_get("ended_at").map_err(|cause| {
        BrokerError::from(RowDecodeError::Column {
            statement: "end_request_read_ended_at",
            column: "ended_at",
            cause,
        })
    })?;
    ended_at.ok_or_else(|| ContractBreach::fact_missing(run, "end time").into())
}

enum CommandProbe {
    NotRecorded,
    AlreadyApplied,
    LostToRetention {
        deleted_below: Option<DateTime<Utc>>,
    },
}

async fn probe_command_id(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &EndRequestCommand,
    deadline: WorkDeadline,
) -> Result<CommandProbe, EndRequestError> {
    let statement = PROBE_COMMAND_ID
        .bind()
        .value(&command.command_id)
        .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
        .value(&OPERATOR_COMMAND_SWEEP_MARK)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let row = first_row(rows)
        .ok_or(RowDecodeError::NoRow {
            statement: PROBE_COMMAND_ID.name(),
        })
        .map_err(BrokerError::from)?;
    let found: Option<Uuid> = column(&row, &PROBE_COMMAND_ID, "command_id")?;
    if found.is_some() {
        let stored_kind: i16 = column(&row, &PROBE_COMMAND_ID, "kind")?;
        let stored_subject: Option<Uuid> = column(&row, &PROBE_COMMAND_ID, "subject_id")?;
        if stored_kind != END_REQUEST_COMMAND_KIND
            || stored_subject != Some(command.target.workflow_run_id)
        {
            return Err(EndRequestError::CommandIdReused {
                command_id: command.command_id,
                stored_kind,
                stored_subject,
            });
        }
        return Ok(CommandProbe::AlreadyApplied);
    }
    let lost = column::<bool>(&row, &PROBE_COMMAND_ID, "lost_to_retention")?;
    if lost && crate::workflow_engine::lifecycle::sweep_mark_applies(command.issuer) {
        return Ok(CommandProbe::LostToRetention {
            deleted_below: column(&row, &PROBE_COMMAND_ID, "deleted_below")?,
        });
    }
    Ok(CommandProbe::NotRecorded)
}

/// The compare-and-swap that writes the end window (state 1, no window yet).
async fn write_end_window(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    command: &EndRequestCommand,
    deadline: WorkDeadline,
) -> Result<EndRequested, EndRequestError> {
    let window = chrono::Duration::from_std(command.window).map_err(|_| {
        EndRequestValidationError::WindowNotRepresentable {
            window: command.window,
        }
    })?;
    let window_micros = window.num_microseconds().unwrap_or(i64::MAX);
    let requested_at = read_run_locked_clock_in(tx, log, deadline).await?;
    let sql = format!(
        "UPDATE perennial.{} SET end_window_ends_at = $3::timestamptz + $4::float8 * interval '1 microsecond' \
         WHERE id = $1 AND retention_class_id = $2 AND state = 1 AND end_window_ends_at IS NULL \
         RETURNING end_window_ends_at",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "end_request_write_end_window",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int8,
        ],
        &[
            &command.target.workflow_run_id,
            &command.target.retention_class_id,
            &requested_at,
            &window_micros,
        ],
        deadline,
    )
    .await?;
    let row = first_row(rows).ok_or_else(|| {
        ContractBreach::impossible(
            format!(
                "the end window of workflow run {}",
                command.target.workflow_run_id
            ),
            "its write changed no row under the lock of the run row",
        )
    })?;
    let column_of = |name: &'static str| {
        row.try_get::<_, DateTime<Utc>>(name)
            .map_err(|cause| RowDecodeError::Column {
                statement: "end_request_write_end_window",
                column: name,
                cause,
            })
    };
    Ok(EndRequested {
        requested_at,
        window_ends_at: column_of("end_window_ends_at").map_err(BrokerError::from)?,
        command_id: command.command_id,
        reason: command.operator_reason.clone(),
    })
}

/// Sends the end request signal through the send path (lock X is held), reusing
/// the already-read leaves and run facts without re-reading them.
async fn send_end_request_signal(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    command: &EndRequestCommand,
    target: LockedSignalTarget<'_>,
    requested: &EndRequested,
    deadline: WorkDeadline,
) -> Result<(), EndRequestError> {
    let payload = encode_end_request_payload(requested)?;
    let sender = match command.issuer {
        EndRequestIssuer::DurableRun {
            workflow_run_id,
            step_seq,
        } => SignalSender::DurableRun {
            workflow_run_id,
            step_seq,
        },
        EndRequestIssuer::Operator | EndRequestIssuer::TaskRun { .. } => SignalSender::Caller,
    };
    let prepared = PreparedSignal {
        target: command.target,
        target_knowledge: SignalTargetKnowledge::Located,
        expected: ExpectedWorkflowRun::any(),
        name: SignalNameKind::EndRequest {
            reason: command.operator_reason.clone(),
        },
        payload_digest: signal_payload_digest(&payload),
        payload_plain: payload,
        match_key: PreparedMatchKey::NoKey,
        dedup_digest: end_request_dedup_digest(command.target.workflow_run_id),
        request_id: command.command_id,
        sender,
    };
    let outcome =
        apply_signal_with_target_in_tx(tx, log, codec, &prepared, target, deadline).await?;
    match outcome {
        SignalApplyOutcome::Written(_) => Ok(()),
        SignalApplyOutcome::Refused(SignalRefusal::NotDeclared) => {
            Err(EndRequestError::ReservedSignalNotRegistered {
                workflow_name: target.facts.workflow_name.clone(),
            })
        }
        SignalApplyOutcome::Refused(refusal) => Err(EndRequestError::SignalRefused(refusal)),
        SignalApplyOutcome::DedupRowFound { .. } => Err(ContractBreach::fact_missing(
            format!(
                "workflow run {}, which has an end request signal,",
                command.target.workflow_run_id
            ),
            "end window",
        )
        .into()),
        SignalApplyOutcome::Absent(reason) => Err(EndRequestError::Absent(reason)),
    }
}

async fn insert_command_row(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    command: &EndRequestCommand,
    applied_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), EndRequestError> {
    let (issued_by_run, issued_by_step): (Option<Uuid>, Option<i32>) = match command.issuer {
        EndRequestIssuer::Operator => (None, None),
        EndRequestIssuer::DurableRun {
            workflow_run_id,
            step_seq,
        } => (Some(workflow_run_id), Some(step_seq)),
        EndRequestIssuer::TaskRun { task_run_id } => (Some(task_run_id), None),
    };
    let statement = INSERT_END_REQUEST_COMMAND
        .bind()
        .value(&command.command_id)
        .value(&command.target.workflow_run_id)
        .value(&issued_by_run)
        .value(&applied_at)
        .value(&issued_by_step)
        .value(&END_REQUEST_COMMAND_KIND)
        .value(&command.operator_reason)
        .finish();
    let _inserted = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_db::db::NotSentCause;
    use perennial_core_model::core::value_codec::ValueCodecError;

    fn lost_connection() -> StatementFailure {
        StatementFailure::NotSent {
            statement: "signal",
            cause: NotSentCause::ConnectionClosed,
        }
    }

    /// The error of a failed signal write says whether it may clear: a failed
    /// statement is a broker error with its class, and each other answer of
    /// the send path stays a signal error.
    #[test]
    fn a_failed_signal_write_keeps_the_class_of_its_cause() {
        let lost = EndRequestError::from(SignalSendError::from(lost_connection()));
        assert!(
            matches!(&lost, EndRequestError::Broker(broker) if broker.is_retryable()),
            "{lost:?}"
        );

        for answer in [
            SignalSendError::Refused(SignalRefusal::NotDeclared),
            SignalSendError::Absent(WorkflowAbsenceReason::RunNotFound),
            SignalSendError::NotEncodable(ValueCodecError::MalformedHeader { header: None }),
            SignalSendError::ClusterSettingsNotRegistered,
            SignalSendError::OutcomeUnknown {
                statement: "commit",
                source: lost_connection(),
            },
        ] {
            let text = answer.to_string();
            let error = EndRequestError::from(answer);
            assert!(
                matches!(&error, EndRequestError::Signal(kept) if kept.to_string() == text),
                "{text}: {error:?}"
            );
        }
    }
}
