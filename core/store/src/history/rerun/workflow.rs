//! The rerun of a workflow run (origin 4): a new root run of the source's
//! version with the source's input; the source does not change.
//!
//! The source is an ended root run that did not complete (failed, cancelled
//! or expired). A child is rerun through its root (`SourceIsChild`). The new
//! run continues the source's operation: the same version, the same input
//! (a hook workflow run's resolved input, stored as its own), its rerun chain
//! root (`rerun_root_workflow_run_id`, the chain's first run), due now, the
//! version's run deadline, and the source's run limit key. One synchronous
//! transaction: the root start of the new run (its id range, its root start
//! id, its limit key, its key row, its arrival and its wake-up entry) and the
//! operator command row (kind 12, answer 3, the new run in the detail). The
//! command id is the new run's id, so a copy of a committed rerun meets the
//! run's key and answers from the command row. A refusal writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::operations::{encode_rerun_operator_detail, OPERATOR_ANSWER_RUN_CREATED};
use crate::broker::claims::is_undefined_table;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, first_row, query_in, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::enqueue_task::ReplayedRunEnd;
use crate::broker::error::BrokerError;
use crate::broker::outbox::{OutboxError, RunDefinition};
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::repeat::{
    end_of_start, probe_operator_command_repeat, wait_and_probe_operator_command_repeat,
    EndOfRepeat, OperatorCommandLock, OperatorCommandRepeatProbe,
};
use crate::broker::run_limits::RunLimitError;
use crate::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowAbsenceReason, WorkflowRunLocation,
};
use crate::history::enqueue::{DeclaredRunLimitBinding, RunLimitKeying};
use crate::history::identity::fingerprint::workflow_rerun_request_digest;
use crate::history::identity::keys::no_creating_run_limit_key_digest;
use crate::history::identity::uuid7::is_client_uuid7;
use crate::workflow_engine::hooks::input_text::EndHookInputTextError;
use crate::workflow_engine::hooks::model::HookRun;
use crate::workflow_engine::hooks::resolve::{resolve_end_hook_input_text, StoredHookInput};
use crate::workflow_engine::signals::target_run::workflow_run_leaves_in;
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart,
    WorkflowStartDeadline, WorkflowStartDue, WorkflowStartItem, WorkflowStartTrace,
    WorkflowStartValidationError,
};
use crate::workflow_engine::start_statement::{
    apply_start_items_with_lineage_on_tx, StartLimitDisposition, StartLineage, StartMode,
    StartWorkflowError, StartWorkflowItemOutcome,
};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, RefusalCause, Row,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{WorkflowOrigin, WorkflowRunState};
use perennial_core_model::core::declarations::{RunLimitScope, WorkflowForm};
use perennial_core_model::core::defaults::{OPERATOR_REASON_MAXIMUM, STORED_VALUE_MAXIMUM};
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::core::value_codec::{decode_stored_bytes, CodecContext, ValueCodec};
use perennial_core_model::core::value_codec::{ValueCodecError, ValueErased};

mod caller;
mod in_step;

pub use caller::{prepare_workflow_rerun_in_caller, write_workflow_rerun_in_caller};
pub use caller::{CallerRerunWriteError, CallerWorkflowRerunOutcome};
pub use in_step::{
    prepare_workflow_rerun_for_relay, prepare_workflow_rerun_in_tx, RelayedWorkflowRerun,
};

/// `perennial_operator_commands.kind` of a workflow run rerun.
pub const OPERATOR_COMMAND_WORKFLOW_RERUN: i16 = 12;

static READ_SOURCE_CHECKOUT: TypedStatement =
    TypedStatement::new("workflow_rerun_read_source_checkout", "SELECT 1", &[]);

static INSERT_WORKFLOW_RERUN_COMMAND: TypedStatement = TypedStatement::new(
    "workflow_rerun_insert_operator_command",
    "INSERT INTO perennial.perennial_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, \
         subject_number, issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) \
     VALUES ($1, $2, NULL, perennial.perennial_now(), NULL, NULL, 12::smallint, 3::smallint, $3, $4)",
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Bytea,
        ParameterType::Text,
    ],
);

/// One rerun of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRerunRequest {
    /// A client-made UUIDv7: the operator command id and the new run's id.
    pub command_id: Uuid,
    pub source: WorkflowRunLocation,
    /// 1 to `OPERATOR_REASON_MAXIMUM` bytes.
    pub operator_reason: String,
    pub key: RerunKey,
    /// The span of the caller of the rerun: the new run starts under it. The
    /// source run's trace is never copied, so a rerun with `None` starts no
    /// trace.
    pub trace: Option<WorkflowStartTrace>,
}

/// The idempotency key of a rerun.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RerunKey {
    Unkeyed,
    /// A keyed rerun: a second rerun with this key answers the first run.
    Keyed(SendOnce),
}

/// The answer of a workflow rerun.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowRerunAnswer {
    /// The new run committed.
    Started {
        workflow_run_id: Uuid,
        rerun_root_workflow_run_id: Uuid,
        due_at: DateTime<Utc>,
        limit: StartLimitDisposition,
    },
    /// A keyed rerun found the run of its key.
    KeyReplayed {
        workflow_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    /// A copy of this command committed before: its run, and whether that
    /// copy found the run of its key (`replayed`) or started a new run.
    AlreadyApplied {
        workflow_run_id: Uuid,
        replayed: bool,
    },
}

/// A rerun that is refused; nothing is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowRerunRefusal {
    /// No source run.
    SourceAbsent(WorkflowAbsenceReason),
    /// The source is a child run: a child is rerun through its root.
    SourceIsChild { root_workflow_run_id: Uuid },
    /// The source has not ended; retry after its end.
    SourceNotEnded { state: WorkflowRunState },
    /// The source completed; only failed, cancelled or expired runs are rerun.
    SourceCompleted,
    /// The codec erased the source's input.
    SourceInputErased(ValueErased),
    /// The key names another request's run.
    KeyConflict {
        key_digest: Uuid,
        existing_workflow_run_id: Uuid,
        existing_end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    /// The REFUSE run limit of the source's version is full for its key.
    RunLimitFull {
        run_limit_id: i32,
        limit_name: String,
        limit_key_digest: Uuid,
        /// The most runs that the limit holds open at once.
        max_open: u32,
    },
    /// The id range of the new run is closed in the source's retention class.
    IdRangeClosed {
        retention_class_id: i16,
        range_id: Option<i32>,
    },
    /// No copy of this command id is recorded, and the sweep may have
    /// deleted it: whether a first copy committed cannot be known.
    RequestRecordLostToRetention { deleted_below: DateTime<Utc> },
}

/// Why a rerun did not answer.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowRerunError {
    #[error("workflow rerun refused: {0:?}")]
    Refused(WorkflowRerunRefusal),
    #[error("operator reason of {bytes} bytes is outside 1..={OPERATOR_REASON_MAXIMUM}")]
    ReasonLength { bytes: usize },
    #[error("command id {command_id} is not a client UUIDv7")]
    CommandIdNotUuid7 { command_id: Uuid },
    /// The source's stored input cannot be decoded now (no codec for its
    /// header, a codec panic): it can clear after a deployment change.
    #[error("the stored input of workflow run {source_run} cannot be decoded: {cause}")]
    SourceInputNotDecoded { source_run: Uuid, cause: String },
    /// The new run's start failed a deployment or validation check (its
    /// version, its retention class, its value limit, its codec).
    #[error("the start of the rerun failed: {0}")]
    Start(StartWorkflowError),
    #[error("the start of the rerun is invalid: {0}")]
    Prepare(WorkflowStartValidationError),
    #[error("commit reply for `{statement}` was lost; repeat with the same command id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    /// The held write (same database, keyed) or the outbox write (a
    /// separate app database) of a rerun in a caller's transaction failed.
    #[error("the held write of the rerun failed: {0}")]
    Held(OutboxError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<StatementFailure> for WorkflowRerunError {
    fn from(failure: StatementFailure) -> Self {
        Self::Broker(BrokerError::from(failure))
    }
}

impl From<RowDecodeError> for WorkflowRerunError {
    fn from(error: RowDecodeError) -> Self {
        Self::Broker(BrokerError::from(error))
    }
}

/// The source facts that a rerun reads, with no lock (an ended run never
/// changes).
#[derive(Debug, Clone, PartialEq, Eq)]
struct RerunSource {
    location: WorkflowRunLocation,
    origin: WorkflowOrigin,
    state: WorkflowRunState,
    root_workflow_run_id: Uuid,
    rerun_root_workflow_run_id: Option<Uuid>,
    workflow_name: String,
    version: i16,
    stored_input: Vec<u8>,
    /// `None` for a graph run; the segment of a durable function run.
    segment: Option<i32>,
    /// The name of the schedule that fired the source (origin 2).
    schedule_name: Option<String>,
    run_limit: SourceRunLimit,
}

impl RerunSource {
    /// What a rerun of this source is: a run of the source's workflow and
    /// version, in the form of the source (a graph run has no segment, a
    /// durable function run has one). Pure.
    fn form(&self) -> WorkflowForm {
        match self.segment {
            None => WorkflowForm::Graph,
            Some(_) => WorkflowForm::DurableFunction,
        }
    }

    fn definition(&self) -> RunDefinition {
        RunDefinition::Workflow {
            workflow_name: self.workflow_name.clone(),
            version: self.version,
            form: self.form(),
        }
    }

    /// What the stored input of the source is, with its codec context. Pure.
    ///
    /// Errors: the stored facts of the source fit no form of an input.
    fn input_form(&self) -> Result<StoredInputForm, BrokerError> {
        let owner = StoredInputOwner {
            workflow_run_id: self.location.workflow_run_id,
            root_workflow_run_id: self.root_workflow_run_id,
            origin: self.origin,
            segment: self.segment,
            schedule_name: self.schedule_name.as_deref(),
        };
        owner.input_form().map_err(BrokerError::from)
    }

    /// The stored input of a source that is a hook workflow run: a reference to
    /// the end of its subject. Pure.
    fn stored_hook_input(&self) -> StoredHookInput<'_> {
        StoredHookInput {
            hook_run: HookRun::Workflow(self.location.workflow_run_id),
            stored: &self.stored_input,
        }
    }

    /// The error of a stored input that cannot be decoded now. Pure.
    fn input_not_decoded(&self, cause: String) -> WorkflowRerunError {
        WorkflowRerunError::SourceInputNotDecoded {
            source_run: self.location.workflow_run_id,
            cause,
        }
    }
}

/// The key of the run limit of a rerun, from the scope of its limit and the
/// key of its source: a whole-limit and an input-field limit keep the key of
/// the source; a per-creating-run limit counts the issuer of the rerun, which
/// is no run, so the rerun is created by no run. Pure.
pub fn rerun_limit_key(keying: &RunLimitKeying, source_key: Uuid) -> Uuid {
    match keying {
        RunLimitKeying::WholeLimit | RunLimitKeying::InputField { .. } => source_key,
        RunLimitKeying::CreatingRun => no_creating_run_limit_key_digest(),
    }
}

/// The run limit place of the source: its limit, how the limit keys its runs,
/// and its key.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SourceRunLimit {
    Unlimited,
    Limited {
        limit_name: String,
        keying: RunLimitKeying,
        limit_key_digest: Uuid,
    },
}

/// Reruns an ended workflow run that did not complete: one synchronous
/// transaction.
///
/// A marked repeat first looks for the recorded command of its first copy. A
/// first copy that still commits then is met by the start: a refused repeat
/// looks for the command once more, and the command answers the call.
///
/// Errors: a refusal (nothing written); an invalid command; a source input
/// that cannot be decoded now; a failed start check; a lost commit reply
/// ([`WorkflowRerunError::OutcomeUnknown`]: repeat with the same command id
/// and `StartMode::Repeat`); a failed statement (nothing committed).
pub async fn rerun_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    notice_pump: Option<&Arc<OpenPools>>,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
    mode: StartMode,
) -> Result<WorkflowRerunAnswer, WorkflowRerunError> {
    validate_rerun(request)?;
    if mode == StartMode::Repeat {
        if let Some(answer) = probe_rerun_command(pool, log, request).await? {
            return Ok(answer);
        }
    }
    let (prepared, lineage) = match prepare_rerun_on_pool(pool, log, codec, request).await {
        Ok(ready) => ready,
        Err(error) if mode == StartMode::Repeat && is_final_pre_commit_error(&error) => {
            return match wait_and_probe_rerun_command(pool, log, request).await? {
                Some(answer) => Ok(answer),
                None => Err(error),
            };
        }
        Err(error) => return Err(error),
    };
    let outcome = commit_rerun(pool, log, request, &prepared, lineage, mode).await?;
    match outcome {
        RerunCommit::Committed(answer) => {
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            Ok(answer)
        }
        RerunCommit::CopyCommitted => {
            probe_rerun_command(pool, log, request)
                .await?
                .ok_or_else(|| {
                    panic!(
                    "workflow run {} exists, but no rerun command {} names it: a client reused a \
                     command id",
                    request.command_id, request.command_id
                )
                })
        }
        RerunCommit::NotStarted(failure) => {
            let first_copy = match (mode, end_of_start(&failure)) {
                (StartMode::Repeat, EndOfRepeat::Refused | EndOfRepeat::RangeNotOpen) => {
                    wait_and_probe_rerun_command(pool, log, request).await?
                }
                (StartMode::Repeat, EndOfRepeat::SaysNothing) | (StartMode::Fresh, _) => None,
            };
            first_copy.map_or_else(|| Err(start_failure(failure)), Ok)
        }
    }
}

async fn prepare_rerun_on_pool(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    request: &WorkflowRerunRequest,
) -> Result<(PreparedWorkflowStart, StartLineage), WorkflowRerunError> {
    let source = read_rerun_source(pool, log, request.source).await?;
    let source = eligible_source(source).map_err(WorkflowRerunError::Refused)?;
    let plain_input = source_plain_input(pool, log, codec, &source).await?;
    let prepared = prepare_rerun_start(request, &source, &plain_input, codec)?;
    let lineage = StartLineage::RerunOf {
        rerun_of_workflow_run_id: source.location.workflow_run_id,
        rerun_root_workflow_run_id: rerun_root_of(&source),
    };
    Ok((prepared, lineage))
}

/// Whether `error`, returned before `commit_rerun`, is a final refusal rather
/// than a fault of the database: a repeat must wait for any open first copy
/// before it answers with such a refusal. Pure.
fn is_final_pre_commit_error(error: &WorkflowRerunError) -> bool {
    match error {
        WorkflowRerunError::Refused(refusal) => match refusal {
            WorkflowRerunRefusal::RequestRecordLostToRetention { .. } => false,
            WorkflowRerunRefusal::SourceAbsent(_)
            | WorkflowRerunRefusal::SourceIsChild { .. }
            | WorkflowRerunRefusal::SourceNotEnded { .. }
            | WorkflowRerunRefusal::SourceCompleted
            | WorkflowRerunRefusal::SourceInputErased(_)
            | WorkflowRerunRefusal::KeyConflict { .. }
            | WorkflowRerunRefusal::RunLimitFull { .. }
            | WorkflowRerunRefusal::IdRangeClosed { .. } => true,
        },
        WorkflowRerunError::SourceInputNotDecoded { .. } | WorkflowRerunError::Prepare(_) => true,
        WorkflowRerunError::Start(failure) => end_of_start(failure) != EndOfRepeat::SaysNothing,
        WorkflowRerunError::ReasonLength { .. }
        | WorkflowRerunError::CommandIdNotUuid7 { .. }
        | WorkflowRerunError::OutcomeUnknown { .. }
        | WorkflowRerunError::Held(_)
        | WorkflowRerunError::Broker(_) => false,
    }
}

/// Validates a rerun at the client boundary. Pure.
pub fn validate_rerun(request: &WorkflowRerunRequest) -> Result<(), WorkflowRerunError> {
    let bytes = request.operator_reason.len();
    if !(1..=OPERATOR_REASON_MAXIMUM).contains(&bytes) {
        return Err(WorkflowRerunError::ReasonLength { bytes });
    }
    if !is_client_uuid7(request.command_id) {
        return Err(WorkflowRerunError::CommandIdNotUuid7 {
            command_id: request.command_id,
        });
    }
    Ok(())
}

/// The first run of the source's rerun chain. Pure.
fn rerun_root_of(source: &RerunSource) -> Uuid {
    source
        .rerun_root_workflow_run_id
        .unwrap_or(source.location.workflow_run_id)
}

/// The source when a rerun may take it: an ended root run that did not
/// complete. Pure.
fn eligible_source(source: SourceRead) -> Result<RerunSource, WorkflowRerunRefusal> {
    let source = match source {
        SourceRead::Absent(reason) => return Err(WorkflowRerunRefusal::SourceAbsent(reason)),
        SourceRead::Found(source) => *source,
    };
    match source.origin {
        WorkflowOrigin::ChildStart => {
            return Err(WorkflowRerunRefusal::SourceIsChild {
                root_workflow_run_id: source.root_workflow_run_id,
            });
        }
        WorkflowOrigin::CallerStart
        | WorkflowOrigin::ScheduleFire
        | WorkflowOrigin::Rerun
        | WorkflowOrigin::DurableStart
        | WorkflowOrigin::EndHook
        | WorkflowOrigin::StartedByTaskRun => {}
    }
    match source.state {
        WorkflowRunState::Failed | WorkflowRunState::Cancelled | WorkflowRunState::Expired => {
            Ok(source)
        }
        WorkflowRunState::Completed => Err(WorkflowRerunRefusal::SourceCompleted),
        state @ (WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused) => {
            Err(WorkflowRerunRefusal::SourceNotEnded { state })
        }
    }
}

/// What the read of a rerun's source found.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SourceRead {
    Found(Box<RerunSource>),
    Absent(WorkflowAbsenceReason),
}

/// Reads the source run, its version, its workflow and its run limit, with
/// no lock.
async fn read_rerun_source(
    pool: &CorePool,
    log: StatementLog,
    location: WorkflowRunLocation,
) -> Result<SourceRead, WorkflowRerunError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_SOURCE_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let read = look_for_source_in(&mut tx, log, location, deadline).await?;
    roll_back(tx, deadline).await?;
    let leaf = match read {
        SourceRow::Found(row) => {
            return Ok(SourceRead::Found(Box::new(decode_source(&row, location)?)));
        }
        SourceRow::Absent(leaf) => leaf,
    };
    // A second transaction: a missing leaf ends the first one.
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let absent_id = (location.workflow_run_id, location.retention_class_id);
    let reason = classify_absent_run_in(&mut tx, log, absent_id, leaf, deadline).await?;
    roll_back(tx, deadline).await?;
    Ok(SourceRead::Absent(reason))
}

/// The row of a rerun's source, or the state of the leaf that has none.
enum SourceRow {
    Found(Row),
    Absent(LeafPresence),
}

/// Looks for the row of the source in the leaf of its id. Retention can drop
/// the leaf between the look at the leaf and the read of its row: the leaf is
/// then missing, and `tx` is aborted.
async fn look_for_source_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<SourceRow, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return Ok(SourceRow::Absent(LeafPresence::Missing));
    };
    match read_source_row_in(tx, log, &leaves.run, location, deadline).await {
        Ok(Some(row)) => Ok(SourceRow::Found(row)),
        Ok(None) => Ok(SourceRow::Absent(LeafPresence::Present)),
        Err(failure) if is_undefined_table(&failure) => {
            Ok(SourceRow::Absent(LeafPresence::Missing))
        }
        Err(failure) => Err(BrokerError::from(failure)),
    }
}

async fn read_source_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<Row>, StatementFailure> {
    let sql = format!(
        "SELECT w.origin, w.state, w.root_workflow_run_id, w.rerun_root_workflow_run_id, \
                w.input, w.segment, w.limit_key_digest, wv.version, wf.name AS workflow_name, \
                rl.name AS run_limit_name, wv.run_limit_scope, rl.key_field AS run_limit_key_field, \
                sn.name AS schedule_name \
         FROM perennial.{run_leaf} w \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         LEFT JOIN perennial.perennial_run_limits rl ON rl.run_limit_id = wv.run_limit_id \
         LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = w.schedule_name_id \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "workflow_rerun_read_source",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    Ok(first_row(rows))
}

fn source_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: "workflow_rerun_read_source",
        column: name,
        cause,
    })
}

/// How the run limit `limit_name` of the source `run` keys its runs, from the
/// stored scope and key field. Pure.
///
/// Errors: a scope outside its CHECK, or an input-field limit with no key field
/// (`perennial_run_limits_scope_matches_key_field`).
pub fn source_keying(
    run: &str,
    limit_name: &str,
    scope: i16,
    key_field: Option<String>,
) -> Result<RunLimitKeying, ContractBreach> {
    let limit = format!("run limit {limit_name:?} of {run}");
    let scope = RunLimitScope::from_i16(scope)
        .map_err(|_| ContractBreach::outside_its_set(&limit, "scope", scope))?;
    match (scope, key_field) {
        (RunLimitScope::WholeLimit, _) => Ok(RunLimitKeying::WholeLimit),
        (RunLimitScope::CreatingRun, _) => Ok(RunLimitKeying::CreatingRun),
        (RunLimitScope::InputField, Some(key_field)) => {
            Ok(RunLimitKeying::InputField { key_field })
        }
        (RunLimitScope::InputField, None) => Err(ContractBreach::fact_missing(
            limit,
            "key field, and it is keyed by an input field",
        )),
    }
}

/// Decodes the source row.
///
/// Errors: a column that does not decode; an origin or a state outside its
/// CHECK, a run limit with no scope or key, or the breach of [`source_keying`].
fn decode_source(row: &Row, location: WorkflowRunLocation) -> Result<RerunSource, BrokerError> {
    let run = format!("workflow run {}", location.workflow_run_id);
    let outside =
        |column: &'static str, code: i16| ContractBreach::outside_its_set(&run, column, code);
    let origin_code: i16 = source_value(row, "origin")?;
    let state_code: i16 = source_value(row, "state")?;
    let limit_name: Option<String> = source_value(row, "run_limit_name")?;
    let scope: Option<i16> = source_value(row, "run_limit_scope")?;
    let key: Option<Uuid> = source_value(row, "limit_key_digest")?;
    let key_field: Option<String> = source_value(row, "run_limit_key_field")?;
    let run_limit = match (limit_name, scope, key) {
        (None, None, None) => SourceRunLimit::Unlimited,
        (Some(limit_name), Some(scope), Some(limit_key_digest)) => SourceRunLimit::Limited {
            keying: source_keying(&run, &limit_name, scope, key_field)?,
            limit_name,
            limit_key_digest,
        },
        (name, scope, key) => {
            return Err(ContractBreach::impossible(
                &run,
                format!(
                    "it has the run limit {name:?} with the scope {scope:?} and the key {key:?}"
                ),
            )
            .into())
        }
    };
    Ok(RerunSource {
        location,
        origin: WorkflowOrigin::from_db_code(origin_code)
            .ok_or_else(|| outside("origin", origin_code))?,
        state: WorkflowRunState::from_db_code(state_code)
            .ok_or_else(|| outside("state", state_code))?,
        root_workflow_run_id: source_value(row, "root_workflow_run_id")?,
        rerun_root_workflow_run_id: source_value(row, "rerun_root_workflow_run_id")?,
        workflow_name: source_value(row, "workflow_name")?,
        version: source_value(row, "version")?,
        stored_input: source_value(row, "input")?,
        segment: source_value(row, "segment")?,
        schedule_name: source_value(row, "schedule_name")?,
        run_limit,
    })
}

/// The plain input of the source: its stored input decoded under its
/// context (a scheduled source's first segment: its schedule's synthetic
/// root; otherwise its tree's root), or, for a hook workflow run, the end
/// hook input text that its stored reference resolves to (the rerun stores
/// it as its own input).
async fn source_plain_input(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    source: &RerunSource,
) -> Result<Vec<u8>, WorkflowRerunError> {
    match source.input_form()? {
        StoredInputForm::HookSubject => {
            let stored = source.stored_hook_input();
            let text = resolve_end_hook_input_text(pool, log, stored, codec).await?;
            plain_input_of_reference(source, text)
        }
        StoredInputForm::Value(context) => plain_input_of_value(source, codec, &context),
    }
}

/// The plain input of the source, a hook workflow run, from the read `text` of
/// the end that its stored input refers to. Pure.
///
/// Errors: an erased value, or a value that cannot be decoded now.
fn plain_input_of_reference(
    source: &RerunSource,
    text: Result<Vec<u8>, EndHookInputTextError>,
) -> Result<Vec<u8>, WorkflowRerunError> {
    match text {
        Ok(text) => Ok(text),
        Err(EndHookInputTextError::ValueErased { erased, .. }) => Err(WorkflowRerunError::Refused(
            WorkflowRerunRefusal::SourceInputErased(erased),
        )),
        Err(other @ EndHookInputTextError::ValueNotDecoded { .. }) => {
            Err(source.input_not_decoded(other.to_string()))
        }
    }
}

/// The plain input of the source from its stored value under `context`. Pure.
///
/// Errors: an erased value, or a value that cannot be decoded now.
fn plain_input_of_value(
    source: &RerunSource,
    codec: Option<&dyn ValueCodec>,
    context: &CodecContext,
) -> Result<Vec<u8>, WorkflowRerunError> {
    match decode_stored_bytes(codec, &source.stored_input, context) {
        Ok(plain) => Ok(plain),
        Err(ValueCodecError::Erased(erased)) => Err(WorkflowRerunError::Refused(
            WorkflowRerunRefusal::SourceInputErased(erased),
        )),
        Err(
            other @ (ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::StoredSizeExceeded { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecReturnedFailure { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }),
        ) => Err(source.input_not_decoded(other.to_string())),
    }
}

/// The root start of the rerun: the source's workflow, version, retention
/// class and limit key, its input encoded for the new run's tree, due now,
/// the version's run deadline, and a request digest of the rerun's own domain
/// (a keyed rerun and a keyed start of one key never replay each other).
fn prepare_rerun_start(
    request: &WorkflowRerunRequest,
    source: &RerunSource,
    plain_input: &[u8],
    codec: Option<&dyn ValueCodec>,
) -> Result<PreparedWorkflowStart, WorkflowRerunError> {
    let declared_run_limit = match &source.run_limit {
        SourceRunLimit::Unlimited => None,
        SourceRunLimit::Limited {
            limit_name,
            keying,
            limit_key_digest,
        } => Some(DeclaredRunLimitBinding {
            limit_name: limit_name.clone(),
            keying: keying.clone(),
            limit_key_digest: rerun_limit_key(keying, *limit_key_digest),
        }),
    };
    let item = WorkflowStartItem {
        workflow_run_id: Some(request.command_id),
        due: WorkflowStartDue::Immediate,
        deadline: WorkflowStartDeadline::OfVersion,
        trace: request.trace.clone(),
        once: match &request.key {
            RerunKey::Unkeyed => None,
            RerunKey::Keyed(once) => Some(once.clone()),
        },
        declared_run_limit,
        ..WorkflowStartItem::new(
            source.workflow_name.clone(),
            Some(source.version),
            source.location.retention_class_id,
            plain_input.to_vec(),
        )
    };
    // The transaction of the rerun checks the size of the input against the
    // registered `stored_value_limit`.
    let config = PrepareWorkflowStartConfig {
        codec,
        stored_value_limit: STORED_VALUE_MAXIMUM,
        ..PrepareWorkflowStartConfig::default()
    };
    let mut prepared =
        prepare_workflow_start(&item, &config).map_err(WorkflowRerunError::Prepare)?;
    prepared.request_digest = workflow_rerun_request_digest(
        &source.workflow_name,
        source.version,
        plain_input,
        source.location.workflow_run_id,
        rerun_root_of(source),
    );
    Ok(prepared)
}

/// What the rerun's transaction did.
#[derive(Debug)]
enum RerunCommit {
    Committed(WorkflowRerunAnswer),
    /// The new run's id exists: a copy of this command committed before.
    CopyCommitted,
    /// The start of the new run ended with this error: nothing committed.
    NotStarted(StartWorkflowError),
}

/// The rerun's transaction: the root start with the rerun lineage, then the
/// operator command row, then the commit.
async fn commit_rerun(
    pool: &CorePool,
    log: StatementLog,
    request: &WorkflowRerunRequest,
    prepared: &PreparedWorkflowStart,
    lineage: StartLineage,
    mode: StartMode,
) -> Result<RerunCommit, WorkflowRerunError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &INSERT_WORKFLOW_RERUN_COMMAND, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let items = std::slice::from_ref(prepared);
    let applied =
        match apply_start_items_with_lineage_on_tx(&mut tx, log, items, lineage, mode, deadline)
            .await
        {
            Ok(applied) => applied,
            Err(StartWorkflowError::WorkflowRunIdConflict { .. }) => {
                roll_back(tx, deadline).await?;
                return Ok(RerunCommit::CopyCommitted);
            }
            Err(failure) => {
                roll_back(tx, deadline).await?;
                return Ok(RerunCommit::NotStarted(failure));
            }
        };
    let outcome = applied.answer.items.into_iter().next().unwrap_or_else(|| {
        panic!(
            "the start of rerun {} returned no item outcome",
            request.command_id
        )
    });
    let (answer, recorded_run, replayed) = rerun_answer(&outcome, lineage);
    let detail = encode_rerun_operator_detail(recorded_run, rerun_root(lineage), replayed);
    let insert = INSERT_WORKFLOW_RERUN_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&request.source.workflow_run_id)
        .value(&detail)
        .value(&request.operator_reason)
        .finish();
    match query_in(&mut tx, log, &insert, deadline).await {
        Ok(_inserted_rows) => {}
        Err(failure) if is_command_row_conflict(&failure) => {
            roll_back(tx, deadline).await?;
            return Ok(RerunCommit::CopyCommitted);
        }
        Err(failure) => return Err(WorkflowRerunError::from(failure)),
    }
    match tx.commit(deadline).await {
        Ok(()) => Ok(RerunCommit::Committed(answer)),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(WorkflowRerunError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(WorkflowRerunError::from(failure)),
        },
    }
}

/// Whether the operator command row of a rerun met a row of its command id: a
/// copy of a keyed rerun replays its key and then meets the first copy's
/// command row. Pure.
fn is_command_row_conflict(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(server),
            ..
        } => {
            server.code().code() == "23505"
                && server.constraint() == Some("perennial_operator_commands_pkey")
        }
        StatementFailure::StatementRefused { .. }
        | StatementFailure::NotSent { .. }
        | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

/// The rerun chain root of a rerun lineage. Pure.
///
/// Panics (a defect): another lineage.
fn rerun_root(lineage: StartLineage) -> Uuid {
    match lineage {
        StartLineage::RerunOf {
            rerun_root_workflow_run_id,
            ..
        }
        | StartLineage::RerunByDurableRun {
            rerun_root_workflow_run_id,
            ..
        } => rerun_root_workflow_run_id,
        StartLineage::Caller
        | StartLineage::ScheduleFire(_)
        | StartLineage::StartedByDurableRun { .. }
        | StartLineage::StartedByTaskRun { .. } => {
            panic!("a workflow rerun committed with the lineage {lineage:?}")
        }
    }
}

/// The answer of a committed rerun, the run that its command row names, and
/// whether a key replayed it. Pure.
pub fn rerun_answer(
    outcome: &StartWorkflowItemOutcome,
    lineage: StartLineage,
) -> (WorkflowRerunAnswer, Uuid, bool) {
    match *outcome {
        StartWorkflowItemOutcome::Started {
            workflow_run_id,
            due_at,
            limit,
            ..
        } => (
            WorkflowRerunAnswer::Started {
                workflow_run_id,
                rerun_root_workflow_run_id: rerun_root(lineage),
                due_at,
                limit,
            },
            workflow_run_id,
            false,
        ),
        StartWorkflowItemOutcome::Replayed {
            workflow_run_id,
            end_kind,
            kept_until,
        } => (
            WorkflowRerunAnswer::KeyReplayed {
                workflow_run_id,
                end_kind,
                kept_until,
            },
            workflow_run_id,
            true,
        ),
    }
}

/// A start failure as the rerun's answer: the refusals of the start that a
/// rerun can meet, or the start's own error. Pure.
fn start_failure(failure: StartWorkflowError) -> WorkflowRerunError {
    let refused = |refusal| WorkflowRerunError::Refused(refusal);
    match failure {
        StartWorkflowError::KeyConflict {
            key_digest,
            existing_workflow_run_id,
            existing_end_kind,
            kept_until,
            ..
        } => refused(WorkflowRerunRefusal::KeyConflict {
            key_digest,
            existing_workflow_run_id,
            existing_end_kind,
            kept_until,
        }),
        StartWorkflowError::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
            ..
        } => refused(WorkflowRerunRefusal::RunLimitFull {
            run_limit_id,
            limit_name,
            limit_key_digest,
            max_open,
        }),
        StartWorkflowError::IdRangeNotOpen {
            retention_class_id,
            range_id,
            ..
        } => refused(WorkflowRerunRefusal::IdRangeClosed {
            retention_class_id,
            range_id,
        }),
        StartWorkflowError::Broker(broker) => WorkflowRerunError::Broker(broker),
        other @ (StartWorkflowError::Validation(_)
        | StartWorkflowError::ClusterSettingsNotRegistered
        | StartWorkflowError::ValueOverRegisteredLimit { .. }
        | StartWorkflowError::BatchTooLarge { .. }
        | StartWorkflowError::ClientClockSkewTooLarge { .. }
        | StartWorkflowError::DeadlineNotAfterDueTime { .. }
        | StartWorkflowError::DueTimeOverMaximum { .. }
        | StartWorkflowError::DeadlineOverMaximum { .. }
        | StartWorkflowError::RetentionClassNotRegistered { .. }
        | StartWorkflowError::WorkflowVersionNotRegistered { .. }
        | StartWorkflowError::WakeUpRouteNotRegistered { .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { .. }
        | StartWorkflowError::OptionsOfDefinitionDiffer { .. }
        | StartWorkflowError::WorkflowRunIdConflict { .. }
        | StartWorkflowError::OutcomeUnknown { .. }) => WorkflowRerunError::Start(other),
    }
}

/// Probes the rerun's command id: a recorded copy answers with its run; a
/// lost record refuses; no record lets the rerun run (`None`).
///
/// Panics (a defect of the client, which never reuses a command id): a row of
/// this id with another kind, answer or subject, or a detail that is not a
/// rerun's.
async fn probe_rerun_command(
    pool: &CorePool,
    log: StatementLog,
    request: &WorkflowRerunRequest,
) -> Result<Option<WorkflowRerunAnswer>, WorkflowRerunError> {
    let probe = probe_operator_command_repeat(pool, log, request.command_id)
        .await
        .map_err(|cause| probe_error(request.command_id, cause))?;
    decode_rerun_command_probe(request, probe)
}

/// Waits until no copy of `request.command_id` holds its root start lock, then
/// probes the rerun's command id in a fresh snapshot.
async fn wait_and_probe_rerun_command(
    pool: &CorePool,
    log: StatementLog,
    request: &WorkflowRerunRequest,
) -> Result<Option<WorkflowRerunAnswer>, WorkflowRerunError> {
    let probe = wait_and_probe_operator_command_repeat(
        pool,
        log,
        request.command_id,
        OperatorCommandLock::RootStart,
    )
    .await
    .map_err(|cause| probe_error(request.command_id, cause))?;
    decode_rerun_command_probe(request, probe)
}

fn probe_error(command_id: Uuid, cause: RunLimitError) -> WorkflowRerunError {
    match cause {
        RunLimitError::Broker(broker) => WorkflowRerunError::Broker(broker),
        other @ (RunLimitError::MaxOpenOutOfRange { .. }
        | RunLimitError::InvalidLimitName { .. }
        | RunLimitError::InvalidOperatorReason { .. }
        | RunLimitError::InvalidCommandId { .. }
        | RunLimitError::NotRegistered { .. }
        | RunLimitError::RequestRecordLostToRetention { .. }
        | RunLimitError::CommandIdReused { .. }
        | RunLimitError::OutcomeUnknown { .. }) => panic!(
            "the command id probe of rerun {command_id} gave {other}, which a probe of a \
             validated command id never gives"
        ),
    }
}

fn decode_rerun_command_probe(
    request: &WorkflowRerunRequest,
    probe: OperatorCommandRepeatProbe,
) -> Result<Option<WorkflowRerunAnswer>, WorkflowRerunError> {
    match probe {
        OperatorCommandRepeatProbe::NotCommitted => Ok(None),
        OperatorCommandRepeatProbe::LostToRetention { deleted_below, .. } => {
            Err(WorkflowRerunError::Refused(
                WorkflowRerunRefusal::RequestRecordLostToRetention { deleted_below },
            ))
        }
        OperatorCommandRepeatProbe::AlreadyApplied {
            kind,
            subject_id,
            answer,
            answer_detail,
            ..
        } => {
            assert!(
                kind == OPERATOR_COMMAND_WORKFLOW_RERUN
                    && answer == OPERATOR_ANSWER_RUN_CREATED
                    && subject_id == Some(request.source.workflow_run_id),
                "command id {} of a workflow rerun of {} names a stored command of kind {kind}, \
                 answer {answer}, subject {subject_id:?}: a client reused a command id",
                request.command_id,
                request.source.workflow_run_id,
            );
            let (workflow_run_id, replayed) = rerun_detail_of(answer_detail.as_deref())
                .unwrap_or_else(|| {
                    panic!(
                        "rerun command {} has no readable detail",
                        request.command_id
                    )
                });
            Ok(Some(WorkflowRerunAnswer::AlreadyApplied {
                workflow_run_id,
                replayed,
            }))
        }
    }
}

/// Bytes of a rerun command's detail: its format byte, the run, the chain
/// root and the replay flag.
pub const RERUN_DETAIL_BYTES: usize = 34;

/// The run that a rerun command's detail names (bytes 1 to 16) and the replay
/// flag (byte 33: 0 a new run, 1 the run of the key). `None` for a detail that
/// is not a rerun detail. Pure.
pub fn rerun_detail_of(detail: Option<&[u8]>) -> Option<(Uuid, bool)> {
    let bytes = detail?;
    if bytes.len() != RERUN_DETAIL_BYTES {
        return None;
    }
    let mut run = [0_u8; 16];
    run.copy_from_slice(bytes.get(1..17)?);
    let replayed = match bytes.get(RERUN_DETAIL_BYTES - 1)? {
        0 => false,
        1 => true,
        _ => return None,
    };
    Some((Uuid::from_bytes(run), replayed))
}
