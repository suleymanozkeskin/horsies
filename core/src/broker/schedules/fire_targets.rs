//! The fire of one fire time of a schedule, for both targets: a task target
//! sends a task run; a workflow target starts a root workflow run of the
//! version that the schedule declares (a graph run is built by its first
//! wake-up, so the scheduler runs no user code).
//!
//! One fire rule for every target: the run's id is the fixed fire id of
//! (schedule name, fire time); the probe of the run row comes first, in both
//! run families (a run of the target's family of this schedule with the
//! definition's request digest: already fired; any other run, also a run of
//! the other family that the fire time made before the schedule's target
//! changed between a task and a workflow: the fire time is held by another
//! run, so one fire time never makes two runs); the run stores the
//! definition's input as stored (the scheduler never decodes it: it stays
//! under the schedule's synthetic codec root), origin 2 with its schedule,
//! who fired it and the fire times skipped before it. A task target takes its
//! fire options (priority, deadline after the fire time); a workflow target
//! takes its version's run deadline. Both run in the repeat mode of their
//! paths: a fire id carries the fire time, not the client clock.
//!
//! The scheduler's fire runs each fire time under a savepoint: a refusal
//! rolls back to it and becomes a refused-fire row; ‹fire_slot› runs in the
//! command's transaction and returns its refusal. Nothing here commits.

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

use super::{
    apply_schedule_fire_item_on_tx, build_prepared_fire_send, first_row,
    load_family_retention_classes_in_tx, load_task_fire_metadata_in_tx,
    probe_existing_fire_run_in_tx, query_in, BrokerError, ExistingFireRun, FireTargetKind,
    FiredRun, RetentionClassMeta, ScheduleError, ScheduleFireLineage, ScheduleRefusalCause,
    SendItemOutcome, SendTaskError, StatementLog, StoredScheduleDefRow, TaskFireMetadata,
    Transaction, WorkDeadline, RELEASE_SAVEPOINT_FIRE_SLOT, ROLLBACK_SAVEPOINT_FIRE_SLOT,
    SAVEPOINT_FIRE_SLOT,
};
use crate::broker::core_rows::column;
use crate::broker::registries::{RetentionFamily, RunLimitScope};
use crate::catalog::WorkflowOrigin;
use crate::core::history::enqueue::DeclaredRunLimitBinding;
use crate::core::task::TaskRunOrigin;
use crate::db::{ParameterType, TypedStatement};
use crate::workflow_engine::start::{
    PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
};
use crate::workflow_engine::start_statement::{
    apply_start_items_with_lineage_on_tx, StartLineage, StartMode, StartWorkflowError,
    StartWorkflowItemOutcome,
};

/// The version of a workflow that the schedule declares, and its run limit
/// facts.
static LOAD_WORKFLOW_FIRE_TARGET: TypedStatement = TypedStatement::new(
    "schedules_load_workflow_fire_target",
    "SELECT w.name AS workflow_name, wv.version, wv.run_limit_scope, \
            rl.name AS run_limit_name, rl.key_field AS run_limit_key_field \
     FROM horsies.horsies_workflows w \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = w.workflow_id \
     LEFT JOIN horsies.horsies_run_limits rl ON rl.run_limit_id = wv.run_limit_id \
     WHERE w.workflow_id = $1 AND wv.version = $2",
    &[ParameterType::Int4, ParameterType::Int2],
);

/// The workflow that a schedule fires: the run starts this version (the
/// version that the schedule declares), so the run limit read with it is the
/// version's own.
pub(super) struct WorkflowFireTarget {
    workflow_name: String,
    version: i16,
    declared_run_limit: Option<DeclaredRunLimitBinding>,
}

/// What a schedule's fire makes runs of.
enum TargetRuns {
    Task(TaskFireMetadata),
    Workflow(WorkflowFireTarget),
}

/// Where the probe of a fixed fire id looks: the run table of the target's
/// family and the run table of the other family, each in every retention
/// class of its family.
struct ProbeScope {
    kind: FireTargetKind,
    target_classes: Vec<(i16, RetentionClassMeta)>,
    other_classes: Vec<(i16, RetentionClassMeta)>,
}

/// The target of a schedule's fires, read once per scheduler transaction
/// after the state row lock.
pub(super) struct FireTarget {
    scope: ProbeScope,
    runs: TargetRuns,
}

/// One fire time to fire.
pub(super) struct SlotToFire {
    pub schedule_name_id: i32,
    pub fire_id: Uuid,
    pub fire_time: DateTime<Utc>,
    pub db_now: DateTime<Utc>,
    pub lineage: ScheduleFireLineage,
}

/// What the scheduler's fire of one fire time did.
pub(super) enum SlotFired {
    /// The run was written; `poke_notices`: route notices or arrivals are owed.
    Fired {
        run: FiredRun,
        route_id: i32,
        poke_notices: bool,
    },
    /// A run of this fire time with the definition's request digest exists.
    AlreadyFired { run: FiredRun },
    /// The fire time is refused: the caller writes its refused-fire row.
    Refused(ScheduleRefusalCause),
    /// The id range is not open yet: no row is written and the caller leaves
    /// the schedule due at this fire time.
    Deferred,
}

/// What a ‹fire_slot› fire of one fire time did.
pub(super) enum CommandFired {
    Fired {
        run: FiredRun,
        route_id: i32,
        poke_notices: bool,
    },
    AlreadyFired {
        run: FiredRun,
    },
}

/// Who holds a fire time's fixed id.
enum FireHolder {
    Free,
    /// A run of the target's family of this schedule with the definition's
    /// request digest.
    ThisFire,
    /// Any other run, named with its family: another schedule's, this
    /// schedule's with another definition (a remove and a new create keep the
    /// fire ids), or a run of the other family (the target changed between a
    /// task and a workflow after the fire time fired).
    AnotherRun(FiredRun),
}

/// A refusal of a fire time, with the facts that ‹fire_slot› returns.
enum FireRefusal {
    IdRangeClosed,
    /// No partition range covers the fire time yet (the range was not provisioned).
    IdRangeNotOpen,
    RunLimitFull {
        limit_name: String,
    },
    /// The target's queue has no claim route that serves its execution mode.
    QueueNotServed,
    ValueOverRegisteredLimit {
        actual_bytes: usize,
        limit_bytes: usize,
    },
}

impl FireRefusal {
    /// The refused-fire cause of the scheduler's row, or `None` for a
    /// fire time whose range is not open: the scheduler defers that fire.
    /// Pure.
    const fn cause(&self) -> Option<ScheduleRefusalCause> {
        match self {
            Self::IdRangeClosed | Self::IdRangeNotOpen => None,
            Self::RunLimitFull { .. } => Some(ScheduleRefusalCause::RunLimitFull),
            Self::QueueNotServed => Some(ScheduleRefusalCause::QueueNotServedForTaskMode),
            Self::ValueOverRegisteredLimit { .. } => {
                Some(ScheduleRefusalCause::ValueOverRegisteredLimit)
            }
        }
    }

    /// The refusal that ‹fire_slot› returns for `name` at `fire_time`. A full
    /// run limit reads its live bound in the command's transaction.
    ///
    /// Errors: the failed read of the bound of a full run limit.
    async fn into_error(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        name: &str,
        fire_time: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> ScheduleError {
        let name = name.to_owned();
        match self {
            Self::IdRangeClosed => ScheduleError::IdRangeClosed { name, fire_time },
            Self::IdRangeNotOpen => ScheduleError::IdRangeNotOpen { name, fire_time },
            Self::RunLimitFull { limit_name } => {
                match read_run_limit_max_open_in_tx(tx, log, &limit_name, deadline).await {
                    Ok(max_open) => ScheduleError::RunLimitFull {
                        name,
                        fire_time,
                        limit_name,
                        max_open,
                    },
                    Err(error) => error,
                }
            }
            Self::QueueNotServed => ScheduleError::QueueNotServedForTaskMode { name, fire_time },
            Self::ValueOverRegisteredLimit {
                actual_bytes,
                limit_bytes,
            } => ScheduleError::ValueOverRegisteredLimit {
                actual_bytes,
                limit_bytes,
            },
        }
    }
}

static READ_RUN_LIMIT_MAX_OPEN: TypedStatement = TypedStatement::new(
    "schedule_fire_read_run_limit_max_open",
    "SELECT max_open FROM horsies.horsies_run_limits WHERE name = $1",
    &[ParameterType::Text],
);

/// The live bound of the run limit `limit_name`, read in the transaction of a
/// fire that the limit refused.
async fn read_run_limit_max_open_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    limit_name: &str,
    deadline: WorkDeadline,
) -> Result<i32, ScheduleError> {
    let statement = READ_RUN_LIMIT_MAX_OPEN.bind().value(&limit_name).finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let row = first_row(rows).ok_or_else(|| {
        BrokerError::HistoryReadContract(format!(
            "run limit {limit_name:?} refused a fire and has no row"
        ))
    })?;
    Ok(column(&row, &READ_RUN_LIMIT_MAX_OPEN, "max_open").map_err(BrokerError::from)?)
}

/// Why the write of a fire's run did not apply.
enum FireFailure {
    Refused(FireRefusal),
    /// The fixed fire id exists: a concurrent fire, or another run.
    RunIdTaken,
    Error(ScheduleError),
}

/// The run that a fire wrote.
struct WrittenRun {
    route_id: i32,
    poke_notices: bool,
}

/// Reads the target of `def` (`load_target_runs_in_tx`) and the retention
/// classes of its run family.
pub(super) async fn load_fire_target_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
    deadline: WorkDeadline,
) -> Result<FireTarget, ScheduleError> {
    let scope = load_probe_scope_in_tx(tx, log, def, deadline).await?;
    let runs = load_target_runs_in_tx(tx, log, def, scope.kind, codec, deadline).await?;
    Ok(FireTarget { scope, runs })
}

async fn load_probe_scope_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    deadline: WorkDeadline,
) -> Result<ProbeScope, ScheduleError> {
    let kind = FireTargetKind::of_stored(def.target_kind, &def.name);
    let target_classes =
        load_family_retention_classes_in_tx(tx, log, kind.family(), deadline).await?;
    let other_classes =
        load_family_retention_classes_in_tx(tx, log, kind.other().family(), deadline).await?;
    Ok(ProbeScope {
        kind,
        target_classes,
        other_classes,
    })
}

/// Reads what a fire of `def` makes runs of: the task's fire metadata, or
/// the workflow's declared version with its run limit.
///
/// Errors: `ScheduleTargetNotRegistered` (no queued task of the id, no
/// version of the workflow); `InputFieldRunLimitNotSupported` (the target's
/// run limit keys on an input field, which the scheduler cannot read); a
/// failed statement. Panics on a definition whose target id does not match
/// its kind (its CHECK pairs them).
async fn load_target_runs_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    kind: FireTargetKind,
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
    deadline: WorkDeadline,
) -> Result<TargetRuns, ScheduleError> {
    let runs = match (
        kind,
        def.task_name_id,
        def.workflow_id.zip(def.workflow_version),
    ) {
        (FireTargetKind::Task, Some(task_name_id), None) => TargetRuns::Task(
            load_task_fire_metadata_in_tx(
                tx,
                log,
                task_name_id,
                &def.name,
                &def.input,
                codec,
                deadline,
            )
            .await?,
        ),
        (FireTargetKind::Workflow, None, Some((workflow_id, version))) => TargetRuns::Workflow(
            load_workflow_fire_target_in_tx(tx, log, def, (workflow_id, version), codec, deadline)
                .await?,
        ),
        (FireTargetKind::Task | FireTargetKind::Workflow, task, workflow) => panic!(
            "schedule {:?}: target kind {kind:?} with task {task:?} and workflow and version \
             {workflow:?} breaks its definition CHECK",
            def.name
        ),
    };
    Ok(runs)
}

async fn load_workflow_fire_target_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    (workflow_id, declared_version): (i32, i16),
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
    deadline: WorkDeadline,
) -> Result<WorkflowFireTarget, ScheduleError> {
    let statement = LOAD_WORKFLOW_FIRE_TARGET
        .bind()
        .value(&workflow_id)
        .value(&declared_version)
        .finish();
    let rows = query_in(tx, log, &statement, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Err(ScheduleError::ScheduleTargetNotRegistered {
            target_name: format!("workflow_id={workflow_id} version {declared_version}"),
        });
    };
    let read = |name: &'static str| -> Result<Option<String>, BrokerError> {
        column(&row, &LOAD_WORKFLOW_FIRE_TARGET, name).map_err(BrokerError::from)
    };
    let workflow_name: String =
        column(&row, &LOAD_WORKFLOW_FIRE_TARGET, "workflow_name").map_err(BrokerError::from)?;
    let version: i16 =
        column(&row, &LOAD_WORKFLOW_FIRE_TARGET, "version").map_err(BrokerError::from)?;
    let scope: Option<i16> =
        column(&row, &LOAD_WORKFLOW_FIRE_TARGET, "run_limit_scope").map_err(BrokerError::from)?;
    let limit_name = read("run_limit_name")?;
    let key_field = read("run_limit_key_field")?;
    let declared_run_limit = declared_fire_limit(
        &workflow_name,
        version,
        scope,
        limit_name,
        key_field.as_deref(),
        (&def.name, &def.input),
        codec,
    )?;
    Ok(WorkflowFireTarget {
        workflow_name,
        version,
        declared_run_limit,
    })
}

/// The run limit that a fire of `version` declares: the whole limit, or the
/// creating run's limit with no creating run (a fire is a root start).
///
/// Errors: `InputFieldRunLimitNotSupported` for a limit keyed on an input
/// field. Panics on a limit with no scope or a scope with no limit (the
/// version's CHECK pairs them) or an unknown scope.
fn declared_fire_limit(
    workflow_name: &str,
    version: i16,
    scope: Option<i16>,
    limit_name: Option<String>,
    key_field: Option<&str>,
    (schedule_name, stored_input): (&str, &[u8]),
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
) -> Result<Option<DeclaredRunLimitBinding>, ScheduleError> {
    let (scope, limit_name) = match (scope, limit_name) {
        (None, None) => return Ok(None),
        (Some(scope), Some(limit_name)) => (scope, limit_name),
        (scope, limit_name) => panic!(
            "version {version} of workflow {workflow_name:?}: run limit {limit_name:?} and scope \
             {scope:?} break the run limit shape CHECK"
        ),
    };
    let scope = RunLimitScope::from_i16(scope).unwrap_or_else(|cause| {
        panic!("version {version} of workflow {workflow_name:?}: run limit scope: {cause}")
    });
    match scope {
        RunLimitScope::WholeLimit => Ok(Some(DeclaredRunLimitBinding::whole(limit_name))),
        RunLimitScope::CreatingRun => Ok(Some(DeclaredRunLimitBinding::creating_run(
            limit_name, None,
        ))),
        RunLimitScope::InputField => {
            let Some(field) = key_field else {
                panic!(
                    "version {version} of workflow {workflow_name:?}: run limit {limit_name:?} \
                     has scope InputField and no key field"
                );
            };
            let key_json =
                schedule_input_field_key_json(codec, schedule_name, stored_input, field)?;
            Ok(Some(DeclaredRunLimitBinding::input_field(
                limit_name, field, &key_json,
            )))
        }
    }
}

/// The plain canonical key text bytes of the top-level field `field` of the
/// stored schedule input, decoded with the app codec under the schedule's
/// synthetic root. The field value must be a JSON string or a signed 64-bit
/// integer. Pure.
pub(super) fn schedule_input_field_key_json(
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
    schedule_name: &str,
    stored_input: &[u8],
    field: &str,
) -> Result<Vec<u8>, ScheduleError> {
    use crate::core::history::identity::fingerprint::schedule_codec_root;
    use crate::core::history::identity::key_text::canonical_key_text;
    use crate::core::value_codec::{decode_stored_bytes, CodecContext, CodecRole};
    let context = CodecContext::new(
        CodecRole::StoredScheduleInput,
        schedule_codec_root(schedule_name),
    );
    let plain = decode_stored_bytes(codec, stored_input, &context).map_err(ScheduleError::Codec)?;
    let plain_text = std::str::from_utf8(&plain).map_err(|_| ScheduleError::InvalidInput {
        reason: format!("the stored input of schedule {schedule_name:?} is not valid UTF-8"),
    })?;
    crate::core::codec::check_json_text(plain_text).map_err(|refusal| {
        ScheduleError::InvalidInput {
            reason: refusal.to_string(),
        }
    })?;
    let fields: std::collections::HashMap<String, Box<serde_json::value::RawValue>> =
        serde_json::from_slice(&plain).map_err(|error| ScheduleError::InvalidInput {
            reason: format!(
                "the stored input of schedule {schedule_name:?} is not a JSON object: {error}"
            ),
        })?;
    let Some(field_raw) = fields.get(field) else {
        return Err(ScheduleError::InputFieldRunLimitKeyMissing {
            schedule_name: schedule_name.to_owned(),
            field: field.to_owned(),
        });
    };
    canonical_key_text(field_raw.get().as_bytes())
        .map(|key| key.into_bytes())
        .map_err(|refused| ScheduleError::InputFieldRunLimitKeyNotCanonical {
            schedule_name: schedule_name.to_owned(),
            field: field.to_owned(),
            reason: refused.to_string(),
        })
}

/// The root start of a workflow fire: the fixed fire id, the pinned version,
/// the definition's class, request digest and stored input, due now, the
/// version's run deadline, no key. Pure.
fn prepared_workflow_fire(
    def: &StoredScheduleDefRow,
    target: &WorkflowFireTarget,
    slot: &SlotToFire,
) -> PreparedWorkflowStart {
    PreparedWorkflowStart {
        workflow_run_id: slot.fire_id,
        workflow_name: target.workflow_name.clone(),
        version: Some(target.version),
        priority_override: None,
        retention_class_id: def.retention_class_id,
        request_digest: def.request_digest,
        encoded_input: def.input.clone(),
        started_at: slot.db_now,
        due: WorkflowStartDue::Immediate,
        deadline: WorkflowStartDeadline::OfVersion,
        once: None,
        declared_run_limit: target.declared_run_limit.clone(),
        trace: None,
    }
}

/// Whether a found run of the target's family `kind` is this schedule's fire
/// of this definition. Pure.
///
/// Panics on an origin outside the run table's CHECK.
fn holder_of(
    kind: FireTargetKind,
    existing: &ExistingFireRun,
    fire_id: Uuid,
    schedule_name_id: i32,
    request_digest: Uuid,
) -> FireHolder {
    let fired_by_a_schedule = match kind {
        FireTargetKind::Task => match TaskRunOrigin::from_db_code(existing.origin) {
            Some(TaskRunOrigin::ScheduleFire) => true,
            Some(
                TaskRunOrigin::Send
                | TaskRunOrigin::Rerun
                | TaskRunOrigin::WorkflowStep
                | TaskRunOrigin::StepHook
                | TaskRunOrigin::RunHook
                | TaskRunOrigin::SentByDurableFunction
                | TaskRunOrigin::SentByTaskRun,
            ) => false,
            None => panic!(
                "a task run has origin {}, outside its CHECK",
                existing.origin
            ),
        },
        FireTargetKind::Workflow => match WorkflowOrigin::from_db_code(existing.origin) {
            Some(WorkflowOrigin::ScheduleFire) => true,
            Some(
                WorkflowOrigin::CallerStart
                | WorkflowOrigin::ChildStart
                | WorkflowOrigin::Rerun
                | WorkflowOrigin::DurableStart
                | WorkflowOrigin::EndHook
                | WorkflowOrigin::StartedByTaskRun,
            ) => false,
            None => panic!(
                "a workflow run has origin {}, outside its CHECK",
                existing.origin
            ),
        },
    };
    let this_fire = fired_by_a_schedule
        && existing.schedule_name_id == Some(schedule_name_id)
        && existing.request_digest == Some(request_digest);
    if this_fire {
        FireHolder::ThisFire
    } else {
        FireHolder::AnotherRun(FiredRun::of_target(kind, fire_id))
    }
}

/// Reads who holds the fixed fire id of `slot`: the run table of the
/// target's family first, then the other family's. Two leaf-named primary
/// key probes per retention class at most; writes nothing.
async fn probe_holder_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    scope: &ProbeScope,
    slot: &SlotToFire,
    deadline: WorkDeadline,
) -> Result<FireHolder, ScheduleError> {
    let in_target_family = probe_existing_fire_run_in_tx(
        tx,
        log,
        scope.kind.family(),
        slot.fire_id,
        def.retention_class_id,
        &scope.target_classes,
        deadline,
    )
    .await?;
    if let Some(found) = in_target_family {
        return Ok(holder_of(
            scope.kind,
            &found,
            slot.fire_id,
            slot.schedule_name_id,
            def.request_digest,
        ));
    }
    let other = scope.kind.other();
    let in_other_family = probe_existing_fire_run_in_tx(
        tx,
        log,
        other.family(),
        slot.fire_id,
        def.retention_class_id,
        &scope.other_classes,
        deadline,
    )
    .await?;
    Ok(match in_other_family {
        None => FireHolder::Free,
        Some(_) => FireHolder::AnotherRun(FiredRun::of_target(other, slot.fire_id)),
    })
}

/// Writes the fire's run: the task send or the workflow start.
async fn write_fire_run_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    runs: &TargetRuns,
    slot: &SlotToFire,
    deadline: WorkDeadline,
) -> Result<WrittenRun, FireFailure> {
    match runs {
        TargetRuns::Task(meta) => {
            let send =
                build_prepared_fire_send(def, meta, slot.fire_id, slot.fire_time, slot.db_now);
            match apply_schedule_fire_item_on_tx(tx, log, &send, slot.lineage, deadline).await {
                Ok(applied) => Ok(WrittenRun {
                    route_id: sent_route(slot.fire_id, applied.answer.items.first()),
                    poke_notices: !applied.notice_routes.is_empty() || applied.state7_drained > 0,
                }),
                Err(error) => Err(task_fire_failure(&def.name, slot.fire_time, error)),
            }
        }
        TargetRuns::Workflow(workflow) => {
            let start = prepared_workflow_fire(def, workflow, slot);
            let lineage = StartLineage::ScheduleFire(slot.lineage);
            let items = std::slice::from_ref(&start);
            match apply_start_items_with_lineage_on_tx(
                tx,
                log,
                items,
                lineage,
                StartMode::Repeat,
                deadline,
            )
            .await
            {
                Ok(applied) => Ok(WrittenRun {
                    route_id: started_route(slot.fire_id, applied.answer.items.first()),
                    poke_notices: !applied.notice_routes.is_empty() || applied.state7_drained > 0,
                }),
                Err(error) => Err(workflow_fire_failure(&def.name, slot.fire_time, error)),
            }
        }
    }
}

/// The route of an unkeyed fire send. Panics on any other answer: an
/// unkeyed send writes its run or fails.
fn sent_route(fire_id: Uuid, outcome: Option<&SendItemOutcome>) -> i32 {
    match outcome {
        Some(SendItemOutcome::Sent { route_id, .. }) => *route_id,
        Some(SendItemOutcome::Replayed { .. }) | None => {
            panic!("the unkeyed fire send of {fire_id} answered {outcome:?}, not a sent run")
        }
    }
}

/// The route of an unkeyed fire start. Panics on any other answer: an
/// unkeyed start writes its run or fails.
fn started_route(fire_id: Uuid, outcome: Option<&StartWorkflowItemOutcome>) -> i32 {
    match outcome {
        Some(StartWorkflowItemOutcome::Started { route_id, .. }) => *route_id,
        Some(StartWorkflowItemOutcome::Replayed { .. }) | None => {
            panic!("the unkeyed fire start of {fire_id} answered {outcome:?}, not a started run")
        }
    }
}

/// The failure of a task fire's send: a refusal of the fire time, the fixed
/// id taken, or an error of the fire with its subject and cause. Pure.
fn task_fire_failure(
    schedule: &str,
    fire_time: DateTime<Utc>,
    error: SendTaskError,
) -> FireFailure {
    match error {
        SendTaskError::IdRangeNotOpen { range_id, .. } => FireFailure::Refused(match range_id {
            None => FireRefusal::IdRangeNotOpen,
            Some(_) => FireRefusal::IdRangeClosed,
        }),
        SendTaskError::RunLimitFull { limit_name, .. } => {
            FireFailure::Refused(FireRefusal::RunLimitFull { limit_name })
        }
        SendTaskError::QueueNotServedForTaskMode { .. } => {
            FireFailure::Refused(FireRefusal::QueueNotServed)
        }
        SendTaskError::ValueOverRegisteredLimit {
            actual_bytes,
            limit_bytes,
            ..
        } => FireFailure::Refused(FireRefusal::ValueOverRegisteredLimit {
            actual_bytes,
            limit_bytes,
        }),
        SendTaskError::BatchTooLarge {
            total_bytes,
            limit_bytes,
        } => FireFailure::Refused(FireRefusal::ValueOverRegisteredLimit {
            actual_bytes: total_bytes,
            limit_bytes,
        }),
        SendTaskError::TaskRunIdConflict { .. } => FireFailure::RunIdTaken,
        SendTaskError::Broker(error) => FireFailure::Error(ScheduleError::Broker(error)),
        other @ (SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::ClientClockSkewTooLarge { .. }
        | SendTaskError::DueTimeOverMaximum { .. }
        | SendTaskError::DeadlineNotAfterDueTime { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::KeyConflict { .. }
        | SendTaskError::OutcomeUnknown { .. }) => FireFailure::Error(
            BrokerError::HistoryReadContract(format!(
                "unexpected send refusal firing schedule {schedule:?} at {fire_time}: {other}"
            ))
            .into(),
        ),
    }
}

/// The failure of a workflow fire's start: a refusal of the fire time, the
/// fixed id taken, or an error of the fire with its subject and cause. Pure.
///
/// Panics on a failure that the fire's start cannot meet: a lost commit
/// reply (the start runs in the fire's uncommitted transaction), a key
/// conflict (a fire has no key), a clock skew (the repeat mode skips it), a
/// deadline before the due time (a fire takes its version's) and a run limit
/// that differs from its version's (the fire reads it from that version).
fn workflow_fire_failure(
    schedule: &str,
    fire_time: DateTime<Utc>,
    error: StartWorkflowError,
) -> FireFailure {
    match error {
        StartWorkflowError::IdRangeNotOpen { range_id, .. } => {
            FireFailure::Refused(match range_id {
                None => FireRefusal::IdRangeNotOpen,
                Some(_) => FireRefusal::IdRangeClosed,
            })
        }
        StartWorkflowError::RunLimitFull { limit_name, .. } => {
            FireFailure::Refused(FireRefusal::RunLimitFull { limit_name })
        }
        StartWorkflowError::WakeUpRouteNotRegistered { .. } => {
            FireFailure::Refused(FireRefusal::QueueNotServed)
        }
        StartWorkflowError::ValueOverRegisteredLimit {
            actual_bytes,
            limit_bytes,
            ..
        } => FireFailure::Refused(FireRefusal::ValueOverRegisteredLimit {
            actual_bytes,
            limit_bytes,
        }),
        StartWorkflowError::BatchTooLarge {
            total_bytes,
            limit_bytes,
        } => FireFailure::Refused(FireRefusal::ValueOverRegisteredLimit {
            actual_bytes: total_bytes,
            limit_bytes,
        }),
        StartWorkflowError::WorkflowRunIdConflict { .. } => FireFailure::RunIdTaken,
        StartWorkflowError::RetentionClassNotRegistered {
            retention_class_id, ..
        } => FireFailure::Error(ScheduleError::RetentionClassNotRegistered { retention_class_id }),
        StartWorkflowError::WorkflowVersionNotRegistered { workflow_name, .. } => {
            FireFailure::Error(ScheduleError::ScheduleTargetNotRegistered {
                target_name: workflow_name,
            })
        }
        StartWorkflowError::Broker(error) => FireFailure::Error(ScheduleError::Broker(error)),
        other @ (StartWorkflowError::Validation(_)
        | StartWorkflowError::ClusterSettingsNotRegistered) => FireFailure::Error(
            BrokerError::HistoryReadContract(format!(
                "unexpected start refusal firing schedule {schedule:?} at {fire_time}: {other}"
            ))
            .into(),
        ),
        defect @ (StartWorkflowError::OutcomeUnknown { .. }
        | StartWorkflowError::KeyConflict { .. }
        | StartWorkflowError::ClientClockSkewTooLarge { .. }
        | StartWorkflowError::DeadlineNotAfterDueTime { .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { .. }) => panic!(
            "the start of the fire of schedule {schedule:?} at {fire_time} failed in a way that \
             a fire cannot meet: {defect}"
        ),
    }
}

/// The scheduler's fire of one fire time, under a savepoint: the probe of
/// its fixed id, then the run's write; a refusal rolls back to the savepoint
/// and is returned for the refused-fire row; a fixed id that a concurrent
/// write took is probed again.
///
/// Errors: the target's errors that no fire time clears by itself (a target
/// not registered, an unexpected refusal) and failed statements; the caller
/// rolls back its transaction.
pub(super) async fn fire_slot_of_scheduler_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    target: &FireTarget,
    slot: &SlotToFire,
    deadline: WorkDeadline,
) -> Result<SlotFired, ScheduleError> {
    let run = FiredRun::of_target(target.scope.kind, slot.fire_id);
    match probe_holder_in_tx(tx, log, def, &target.scope, slot, deadline).await? {
        FireHolder::Free => {}
        FireHolder::ThisFire => return Ok(SlotFired::AlreadyFired { run }),
        FireHolder::AnotherRun(_) => {
            return Ok(SlotFired::Refused(
                ScheduleRefusalCause::FireTimeTakenByAnotherRun,
            ))
        }
    }
    run_script(tx, log, &SAVEPOINT_FIRE_SLOT, deadline).await?;
    let written = write_fire_run_in_tx(tx, log, def, &target.runs, slot, deadline).await;
    let failure = match written {
        Ok(written) => {
            run_script(tx, log, &RELEASE_SAVEPOINT_FIRE_SLOT, deadline).await?;
            return Ok(SlotFired::Fired {
                run,
                route_id: written.route_id,
                poke_notices: written.poke_notices,
            });
        }
        Err(failure) => failure,
    };
    log.log_script(&ROLLBACK_SAVEPOINT_FIRE_SLOT);
    tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_FIRE_SLOT, deadline)
        .await
        .map_err(BrokerError::from)?;
    run_script(tx, log, &RELEASE_SAVEPOINT_FIRE_SLOT, deadline).await?;
    match failure {
        FireFailure::Refused(FireRefusal::IdRangeClosed | FireRefusal::IdRangeNotOpen) => {
            Ok(SlotFired::Deferred)
        }
        FireFailure::Refused(refusal) => match refusal.cause() {
            Some(cause) => Ok(SlotFired::Refused(cause)),
            None => Ok(SlotFired::Deferred),
        },
        FireFailure::RunIdTaken => {
            match probe_holder_in_tx(tx, log, def, &target.scope, slot, deadline).await? {
                FireHolder::ThisFire => Ok(SlotFired::AlreadyFired { run }),
                FireHolder::Free | FireHolder::AnotherRun(_) => Ok(SlotFired::Refused(
                    ScheduleRefusalCause::FireTimeTakenByAnotherRun,
                )),
            }
        }
        FireFailure::Error(error) => Err(error),
    }
}

/// The ‹fire_slot› fire of one fire time, in the command's transaction: the
/// probe of its fixed id in both run families first (a fire time fired
/// before answers so even if its target changed since: the holder of the
/// other family is named in the refusal), then the target's read and the
/// run's write.
///
/// Errors: `FireTimeTakenByAnotherRun`, `IdRangeClosed`, `IdRangeNotOpen`,
/// `RunLimitFull`, `QueueNotServedForTaskMode`, `ValueOverRegisteredLimit`
/// (nothing written; the caller rolls back), the target's errors and failed
/// statements.
pub(super) async fn fire_slot_of_command_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    slot: &SlotToFire,
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
    deadline: WorkDeadline,
) -> Result<CommandFired, ScheduleError> {
    let scope = load_probe_scope_in_tx(tx, log, def, deadline).await?;
    let run = FiredRun::of_target(scope.kind, slot.fire_id);
    let held = |existing_run: FiredRun| ScheduleError::FireTimeTakenByAnotherRun {
        name: def.name.clone(),
        fire_time: slot.fire_time,
        existing_run,
    };
    match probe_holder_in_tx(tx, log, def, &scope, slot, deadline).await? {
        FireHolder::Free => {}
        FireHolder::ThisFire => return Ok(CommandFired::AlreadyFired { run }),
        FireHolder::AnotherRun(holder) => return Err(held(holder)),
    }
    let runs = load_target_runs_in_tx(tx, log, def, scope.kind, codec, deadline).await?;
    match write_fire_run_in_tx(tx, log, def, &runs, slot, deadline).await {
        Ok(written) => Ok(CommandFired::Fired {
            run,
            route_id: written.route_id,
            poke_notices: written.poke_notices,
        }),
        Err(FireFailure::Refused(refusal)) => Err(refusal
            .into_error(tx, log, &def.name, slot.fire_time, deadline)
            .await),
        Err(FireFailure::RunIdTaken) => Err(held(run)),
        Err(FireFailure::Error(error)) => Err(error),
    }
}

async fn run_script(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    script: &'static crate::db::SqlScript,
    deadline: WorkDeadline,
) -> Result<(), ScheduleError> {
    log.log_script(script);
    tx.run_script(script, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    fn found(origin: i16, schedule_name_id: Option<i32>, digest: Option<Uuid>) -> ExistingFireRun {
        ExistingFireRun {
            origin,
            schedule_name_id,
            request_digest: digest,
        }
    }

    #[test]
    fn a_found_run_is_this_fire_only_with_origin_2_this_schedule_and_this_digest() {
        let digest = Uuid::from_u128(7);
        let fire_id = Uuid::from_u128(9);
        for kind in [FireTargetKind::Task, FireTargetKind::Workflow] {
            let held = FiredRun::of_target(kind, fire_id);
            let this = holder_of(kind, &found(2, Some(4), Some(digest)), fire_id, 4, digest);
            assert!(matches!(this, FireHolder::ThisFire));
            let other_digest = holder_of(
                kind,
                &found(2, Some(4), Some(Uuid::nil())),
                fire_id,
                4,
                digest,
            );
            assert!(matches!(other_digest, FireHolder::AnotherRun(run) if run == held));
            let other_schedule =
                holder_of(kind, &found(2, Some(5), Some(digest)), fire_id, 4, digest);
            assert!(matches!(other_schedule, FireHolder::AnotherRun(run) if run == held));
            let a_send = holder_of(kind, &found(1, None, Some(digest)), fire_id, 4, digest);
            assert!(matches!(a_send, FireHolder::AnotherRun(run) if run == held));
        }
    }

    #[test]
    fn a_fire_declares_the_whole_or_creating_run_limit_and_keys_an_input_field_limit_from_the_stored_input(
    ) {
        use crate::core::value_codec::CODEC_HEADER_PLAIN;
        let mut stored = vec![CODEC_HEADER_PLAIN];
        stored.extend_from_slice(br#"{"tenant":"acme","amount":2}"#);
        assert!(matches!(
            declared_fire_limit("wf", 1, None, None, None, ("sched", b""), None),
            Ok(None)
        ));
        let whole = declared_fire_limit(
            "wf",
            1,
            Some(1),
            Some("lim".to_owned()),
            None,
            ("sched", &stored),
            None,
        )
        .expect("whole")
        .expect("a limit");
        assert_eq!(whole, DeclaredRunLimitBinding::whole("lim"));
        let creating = declared_fire_limit(
            "wf",
            1,
            Some(3),
            Some("lim".to_owned()),
            None,
            ("sched", &stored),
            None,
        )
        .expect("creating run")
        .expect("a limit");
        assert_eq!(creating, DeclaredRunLimitBinding::creating_run("lim", None));
        let input_field = declared_fire_limit(
            "wf",
            1,
            Some(2),
            Some("lim".to_owned()),
            Some("tenant"),
            ("sched", &stored),
            None,
        )
        .expect("input field")
        .expect("a limit");
        assert_eq!(
            input_field,
            DeclaredRunLimitBinding::input_field("lim", "tenant", br#""acme""#)
        );
        assert!(matches!(
            declared_fire_limit(
                "wf",
                1,
                Some(2),
                Some("lim".to_owned()),
                Some("missing"),
                ("sched", &stored),
                None,
            ),
            Err(ScheduleError::InputFieldRunLimitKeyMissing { schedule_name, field })
                if schedule_name == "sched" && field == "missing"
        ));
    }

    #[test]
    fn an_input_field_value_that_is_not_a_canonical_key_text_refuses_the_fire() {
        use crate::core::value_codec::CODEC_HEADER_PLAIN;
        for text in [
            r#"{"tenant":null}"#,
            r#"{"tenant":1.5}"#,
            r#"{"tenant":[1]}"#,
            r#"{"tenant":{"a":1}}"#,
            r#"{"tenant":true}"#,
            r#"{"tenant":9223372036854775808}"#,
        ] {
            let mut bad = vec![CODEC_HEADER_PLAIN];
            bad.extend_from_slice(text.as_bytes());
            let refused = declared_fire_limit(
                "wf",
                1,
                Some(2),
                Some("lim".to_owned()),
                Some("tenant"),
                ("sched", &bad),
                None,
            )
            .expect_err("a non-canonical key value is refused");
            assert!(
                matches!(
                    refused,
                    ScheduleError::InputFieldRunLimitKeyNotCanonical { .. }
                ),
                "{text}: {refused:?}"
            );
        }
        let mut escaped = vec![CODEC_HEADER_PLAIN];
        escaped.extend_from_slice(br#"{"tenant":"a\u0062"}"#);
        let canonical = declared_fire_limit(
            "wf",
            1,
            Some(2),
            Some("lim".to_owned()),
            Some("tenant"),
            ("sched", &escaped),
            None,
        )
        .expect("a text key")
        .expect("a limit");
        assert_eq!(
            canonical,
            DeclaredRunLimitBinding::input_field("lim", "tenant", br#""ab""#)
        );
    }

    #[test]
    fn a_stored_schedule_input_with_duplicate_keys_is_refused() {
        use crate::core::value_codec::CODEC_HEADER_PLAIN;
        let mut dup = vec![CODEC_HEADER_PLAIN];
        dup.extend_from_slice(br#"{"tenant":"a","tenant":"b"}"#);
        let refused = declared_fire_limit(
            "wf",
            1,
            Some(2),
            Some("lim".to_owned()),
            Some("tenant"),
            ("sched", &dup),
            None,
        )
        .expect_err("duplicate keys in stored schedule input must be refused");
        assert!(
            matches!(&refused, ScheduleError::InvalidInput { reason } if reason.contains("repeats the key")),
            "unexpected error: {refused}"
        );
    }

    #[test]
    fn a_fire_with_no_open_range_is_refused_as_not_open_and_a_closed_range_as_closed() {
        let at = DateTime::<Utc>::UNIX_EPOCH;
        for range_id in [None, Some(4)] {
            let task = task_fire_failure(
                "s",
                at,
                SendTaskError::IdRangeNotOpen {
                    item_index: 0,
                    retention_class_id: 1,
                    range_id,
                },
            );
            match (range_id, task) {
                (None, FireFailure::Refused(FireRefusal::IdRangeNotOpen))
                | (Some(_), FireFailure::Refused(FireRefusal::IdRangeClosed)) => {}
                (_, _) => panic!("unexpected task fire failure"),
            }
            let workflow = workflow_fire_failure(
                "s",
                at,
                StartWorkflowError::IdRangeNotOpen {
                    item_index: 0,
                    retention_class_id: 1,
                    range_id,
                },
            );
            match (range_id, workflow) {
                (None, FireFailure::Refused(FireRefusal::IdRangeNotOpen))
                | (Some(_), FireFailure::Refused(FireRefusal::IdRangeClosed)) => {}
                (_, _) => panic!("unexpected workflow fire failure"),
            }
        }
    }

    #[test]
    fn each_refusal_names_its_refused_fire_cause() {
        let causes = [
            FireRefusal::IdRangeClosed.cause(),
            FireRefusal::IdRangeNotOpen.cause(),
            FireRefusal::RunLimitFull {
                limit_name: "lim".to_owned(),
            }
            .cause(),
            FireRefusal::QueueNotServed.cause(),
            FireRefusal::ValueOverRegisteredLimit {
                actual_bytes: 2,
                limit_bytes: 1,
            }
            .cause(),
        ];
        assert_eq!(
            causes,
            [
                None,
                None,
                Some(ScheduleRefusalCause::RunLimitFull),
                Some(ScheduleRefusalCause::QueueNotServedForTaskMode),
                Some(ScheduleRefusalCause::ValueOverRegisteredLimit),
            ]
        );
    }
}
