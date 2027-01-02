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
//! rolls back to it and becomes a refused-fire row, except for a fire time
//! whose id range is not open yet: that one is deferred and writes no row.
//! ‹fire_slot› runs in the command's transaction and returns its refusal.
//! Nothing here commits.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Display;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::over_days::WaitingDays;
use super::{
    apply_schedule_fire_item_on_tx, build_prepared_fire_send, first_row,
    load_family_retention_classes_in_tx, load_task_fire_metadata_in_tx,
    probe_existing_fire_run_in_tx, query_in, BrokerError, ExistingFireRun, FireTargetKind,
    FiredRun, ScheduleError, ScheduleFireLineage, SendItemOutcome, SendTaskError, StatementLog,
    StoredScheduleDefRow, TaskFireMetadata, Transaction, WorkDeadline, RELEASE_SAVEPOINT_FIRE_SLOT,
    ROLLBACK_SAVEPOINT_FIRE_SLOT, SAVEPOINT_FIRE_SLOT,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::column;
use crate::history::enqueue::DeclaredRunLimitBinding;
use crate::history::periods::aligned_range_for_date;
use crate::workflow_engine::start::{
    PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
};
use crate::workflow_engine::start_statement::{
    apply_start_items_with_lineage_on_tx, StartLineage, StartMode, StartWorkflowError,
    StartWorkflowItemOutcome,
};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::{ParameterType, TypedStatement};
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::declarations::{RetentionFamily, RunLimitScope};
use perennial_core_model::core::fire_deferral::FireDeferralCause;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;

/// The version of a workflow that the schedule declares, and its run limit
/// facts.
static LOAD_WORKFLOW_FIRE_TARGET: TypedStatement = TypedStatement::new(
    "schedules_load_workflow_fire_target",
    "SELECT w.name AS workflow_name, wv.version, wv.run_limit_scope, \
            rl.name AS run_limit_name, rl.key_field AS run_limit_key_field \
     FROM perennial.perennial_workflows w \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_id = w.workflow_id \
     LEFT JOIN perennial.perennial_run_limits rl ON rl.run_limit_id = wv.run_limit_id \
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
    /// The fire time waits: no row is written and the caller leaves the schedule
    /// due at this fire time.
    Deferred(FireDeferralCause),
}

impl SlotFired {
    /// This answer for the run `run_id`, with the days that wait for their storage: a
    /// refusal because no range holds the run is a deferral. Pure.
    pub(super) fn with_waiting_days(self, waiting: &WaitingDays, run_id: Uuid) -> Self {
        match (self, waiting.deferral_of(run_id)) {
            (Self::Refused(ScheduleRefusalCause::IdRangeClosed), Some(cause)) => {
                Self::Deferred(cause)
            }
            (answer, _) => answer,
        }
    }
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
    /// The period of the fire time ended, and its id range takes no new run:
    /// it is closed, or it was never made.
    IdRangeClosed,
    /// The id range of the fire time is not open yet: its period did not end.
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
    /// What the scheduler does with this refusal: the refused-fire row of its
    /// cause, or the wait for a range that is not open yet. Pure.
    const fn of_scheduler(&self) -> SlotFired {
        match self {
            Self::IdRangeNotOpen => SlotFired::Deferred(FireDeferralCause::IdRangeNotOpen),
            Self::IdRangeClosed => SlotFired::Refused(ScheduleRefusalCause::IdRangeClosed),
            Self::RunLimitFull { .. } => SlotFired::Refused(ScheduleRefusalCause::RunLimitFull),
            Self::QueueNotServed => {
                SlotFired::Refused(ScheduleRefusalCause::QueueNotServedForTaskMode)
            }
            Self::ValueOverRegisteredLimit { .. } => {
                SlotFired::Refused(ScheduleRefusalCause::ValueOverRegisteredLimit)
            }
        }
    }

    /// The refusal that ‹fire_slot› returns for `def` at `fire_time`. A full
    /// run limit reads its live bound in the command's transaction.
    ///
    /// Errors: the failed read of the bound of a full run limit.
    async fn into_error(
        self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        def: &StoredScheduleDefRow,
        fire_time: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> ScheduleError {
        let name = def.name.clone();
        match self {
            Self::IdRangeClosed => ScheduleError::IdRangeClosed {
                name,
                fire_time,
                retention_class_id: def.retention_class_id,
            },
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
    "SELECT max_open FROM perennial.perennial_run_limits WHERE name = $1",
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
        ContractBreach::row_missing(
            format!("run limit {limit_name:?}, which refused a fire,"),
            "perennial_run_limits",
        )
    })?;
    Ok(column(&row, &READ_RUN_LIMIT_MAX_OPEN, "max_open").map_err(BrokerError::from)?)
}

/// The fire time whose run did not write, and what tells whether its id range
/// can still open.
struct UnwrittenFire<'a> {
    schedule: &'a str,
    fire_time: DateTime<Utc>,
    db_now: DateTime<Utc>,
    /// The retention class of the run.
    class_id: i16,
    /// The retention classes of the run's family.
    classes: &'a [(i16, RetentionClassMeta)],
}

impl<'a> UnwrittenFire<'a> {
    /// The fire of `def` at the fire time of `slot`, with the classes of
    /// `scope`. Pure.
    fn of(def: &'a StoredScheduleDefRow, scope: &'a ProbeScope, slot: &SlotToFire) -> Self {
        Self {
            schedule: &def.name,
            fire_time: slot.fire_time,
            db_now: slot.db_now,
            class_id: def.retention_class_id,
            classes: &scope.target_classes,
        }
    }

    /// The refusal of a fire time whose id range did not take the run: the
    /// range is not open, or none holds the fire time.
    ///
    /// The partition coverage looks after the range of the present period and
    /// the ranges ahead of it (`aligned_ranges_ahead` from the day of the
    /// database clock). So a fire time of these periods waits for its range,
    /// and a fire time of a period that ended has none to wait for. Pure.
    fn range_refusal(&self) -> FireRefusal {
        match self.period_ended() {
            true => FireRefusal::IdRangeClosed,
            false => FireRefusal::IdRangeNotOpen,
        }
    }

    /// Whether the period of the fire time in its class ended before the day
    /// of the database clock. The period of a class that is kept for ever
    /// never ends. Pure.
    ///
    /// Panics for a class that is not in the family of the run: the send and
    /// the start refuse such a class before they look for an id range.
    fn period_ended(&self) -> bool {
        let class = self
            .classes
            .iter()
            .find(|(class_id, _)| *class_id == self.class_id)
            .map(|(_, class)| *class);
        match class {
            Some(RetentionClassMeta::Period { leaf_days }) => {
                let (_, end) = aligned_range_for_date(self.fire_time.date_naive(), leaf_days);
                end <= self.db_now.date_naive()
            }
            Some(RetentionClassMeta::Forever) => false,
            None => panic!(
                "the fire of schedule {:?} at {} met an id range of retention class {}, which is \
                 no class of its run family",
                self.schedule, self.fire_time, self.class_id
            ),
        }
    }
}

impl UnwrittenFire<'_> {
    /// The error of a fire whose send or start was refused for `cause`, which a
    /// fire of a registered definition does not meet. Pure.
    fn refused_by(&self, cause: impl Display) -> ScheduleError {
        ContractBreach::impossible(
            format!(
                "the fire of schedule {:?} at {}",
                self.schedule, self.fire_time
            ),
            format!("its run was refused: {cause}"),
        )
        .into()
    }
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
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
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
    let kind = FireTargetKind::of_stored(def.target_kind, &def.name)?;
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
/// Errors: `ScheduleTargetNotQueued` (the task is a database step task now);
/// `ScheduleTargetNotRegistered` (no version of the workflow); `InputFieldRunLimitNotSupported` (the target's
/// run limit keys on an input field, which the scheduler cannot read); a
/// failed statement; a definition whose target id does not match its kind (its
/// CHECK pairs them).
async fn load_target_runs_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    kind: FireTargetKind,
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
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
        (FireTargetKind::Task | FireTargetKind::Workflow, task, workflow) => {
            return Err(ContractBreach::impossible(
                format!("schedule {:?}", def.name),
                format!(
                    "its target kind {kind:?} comes with the task {task:?} and the workflow and \
                     version {workflow:?}"
                ),
            )
            .into())
        }
    };
    Ok(runs)
}

async fn load_workflow_fire_target_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    def: &StoredScheduleDefRow,
    (workflow_id, declared_version): (i32, i16),
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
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
/// Errors: a key field that the stored input does not hold as a key text; a
/// limit with no scope or a scope with no limit (the version's CHECK pairs
/// them), an unknown scope, or a limit keyed on an input field that names none.
fn declared_fire_limit(
    workflow_name: &str,
    version: i16,
    scope: Option<i16>,
    limit_name: Option<String>,
    key_field: Option<&str>,
    (schedule_name, stored_input): (&str, &[u8]),
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
) -> Result<Option<DeclaredRunLimitBinding>, ScheduleError> {
    let target = format!("version {version} of workflow {workflow_name:?}");
    let (scope, limit_name) = match (scope, limit_name) {
        (None, None) => return Ok(None),
        (Some(scope), Some(limit_name)) => (scope, limit_name),
        (scope, limit_name) => {
            return Err(ContractBreach::impossible(
                target,
                format!("it has the run limit {limit_name:?} with the scope {scope:?}"),
            )
            .into())
        }
    };
    let scope = RunLimitScope::from_i16(scope)
        .map_err(|cause| ContractBreach::does_not_decode(&target, cause))?;
    match scope {
        RunLimitScope::WholeLimit => Ok(Some(DeclaredRunLimitBinding::whole(limit_name))),
        RunLimitScope::CreatingRun => Ok(Some(DeclaredRunLimitBinding::creating_run(
            limit_name, None,
        ))),
        RunLimitScope::InputField => {
            let field = key_field.ok_or_else(|| {
                ContractBreach::fact_missing(
                    format!("run limit {limit_name:?} of {target}"),
                    "key field, and its scope is an input field",
                )
            })?;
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
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
    schedule_name: &str,
    stored_input: &[u8],
    field: &str,
) -> Result<Vec<u8>, ScheduleError> {
    use crate::history::identity::fingerprint::schedule_codec_root;
    use perennial_core_model::core::keys::key_text::canonical_key_text;
    use perennial_core_model::core::value_codec::{
        decode_stored_bytes_borrowed, CodecContext, CodecRole,
    };
    let context = CodecContext::new(
        CodecRole::StoredScheduleInput,
        schedule_codec_root(schedule_name),
    );
    let plain = decode_stored_bytes_borrowed(codec, stored_input, &context)
        .map_err(ScheduleError::Codec)?;
    let plain_text = std::str::from_utf8(&plain).map_err(|_| ScheduleError::InvalidInput {
        reason: format!("the stored input of schedule {schedule_name:?} is not valid UTF-8"),
    })?;
    perennial_core_model::core::codec::check_json_text(plain_text).map_err(|refusal| {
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
/// Errors: an origin outside the CHECK of the run table.
fn holder_of(
    kind: FireTargetKind,
    existing: &ExistingFireRun,
    fire_id: Uuid,
    schedule_name_id: i32,
    request_digest: Uuid,
) -> Result<FireHolder, ContractBreach> {
    let outside = |run: &str| {
        ContractBreach::outside_its_set(format!("{run} {fire_id}"), "origin", existing.origin)
    };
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
            None => return Err(outside("task run")),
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
            None => return Err(outside("workflow run")),
        },
    };
    let this_fire = fired_by_a_schedule
        && existing.schedule_name_id == Some(schedule_name_id)
        && existing.request_digest == Some(request_digest);
    Ok(match this_fire {
        true => FireHolder::ThisFire,
        false => FireHolder::AnotherRun(FiredRun::of_target(kind, fire_id)),
    })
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
        )?);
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
    (scope, runs): (&ProbeScope, &TargetRuns),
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
                    poke_notices: applied.owes_notices(),
                }),
                Err(error) => Err(task_fire_failure(
                    &UnwrittenFire::of(def, scope, slot),
                    error,
                )),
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
                    poke_notices: applied.owes_notices(),
                }),
                Err(error) => Err(workflow_fire_failure(
                    &UnwrittenFire::of(def, scope, slot),
                    error,
                )),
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
fn task_fire_failure(fire: &UnwrittenFire<'_>, error: SendTaskError) -> FireFailure {
    match error {
        SendTaskError::IdRangeNotOpen { .. } => FireFailure::Refused(fire.range_refusal()),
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
        SendTaskError::OutcomeUnknown { source, .. } => {
            FireFailure::Error(BrokerError::from(source).into())
        }
        other @ (SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::ClientClockSkewTooLarge { .. }
        | SendTaskError::DueTimeOverMaximum { .. }
        | SendTaskError::DeadlineNotAfterDueTime { .. }
        | SendTaskError::DeadlineOverMaximum { .. }
        | SendTaskError::RetentionClassNotRegistered { .. }
        | SendTaskError::TaskNotRegistered { .. }
        | SendTaskError::TaskNotQueued { .. }
        | SendTaskError::QueueNotRegistered { .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }
        | SendTaskError::KeyConflict { .. }) => FireFailure::Error(fire.refused_by(other)),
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
fn workflow_fire_failure(fire: &UnwrittenFire<'_>, error: StartWorkflowError) -> FireFailure {
    match error {
        StartWorkflowError::IdRangeNotOpen { .. } => FireFailure::Refused(fire.range_refusal()),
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
        | StartWorkflowError::DueTimeOverMaximum { .. }
        | StartWorkflowError::DeadlineOverMaximum { .. }
        | StartWorkflowError::ClusterSettingsNotRegistered
        | StartWorkflowError::OptionsOfDefinitionDiffer { .. }) => {
            FireFailure::Error(fire.refused_by(other))
        }
        defect @ (StartWorkflowError::OutcomeUnknown { .. }
        | StartWorkflowError::KeyConflict { .. }
        | StartWorkflowError::ClientClockSkewTooLarge { .. }
        | StartWorkflowError::DeadlineNotAfterDueTime { .. }
        | StartWorkflowError::RunLimitOfDefinitionDiffers { .. }) => panic!(
            "the start of the fire of schedule {:?} at {} failed in a way that a fire cannot \
             meet: {defect}",
            fire.schedule, fire.fire_time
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
    let parts = (&target.scope, &target.runs);
    let written = write_fire_run_in_tx(tx, log, def, parts, slot, deadline).await;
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
        FireFailure::Refused(refusal) => Ok(refusal.of_scheduler()),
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
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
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
    match write_fire_run_in_tx(tx, log, def, (&scope, &runs), slot, deadline).await {
        Ok(written) => Ok(CommandFired::Fired {
            run,
            route_id: written.route_id,
            poke_notices: written.poke_notices,
        }),
        Err(FireFailure::Refused(refusal)) => Err(refusal
            .into_error(tx, log, def, slot.fire_time, deadline)
            .await),
        Err(FireFailure::RunIdTaken) => Err(held(run)),
        Err(FireFailure::Error(error)) => Err(error),
    }
}

async fn run_script(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    script: &'static perennial_core_db::db::SqlScript,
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
            assert!(matches!(this, Ok(FireHolder::ThisFire)));
            for another in [
                found(2, Some(4), Some(Uuid::nil())),
                found(2, Some(5), Some(digest)),
                found(1, None, Some(digest)),
            ] {
                let holder = holder_of(kind, &another, fire_id, 4, digest);
                assert!(matches!(holder, Ok(FireHolder::AnotherRun(run)) if run == held));
            }
        }
    }

    #[test]
    fn a_found_run_with_an_origin_outside_its_check_is_an_error_that_names_the_run() {
        let fire_id = Uuid::from_u128(9);
        for (kind, run) in [
            (FireTargetKind::Task, "task run"),
            (FireTargetKind::Workflow, "workflow run"),
        ] {
            let Err(refused) = holder_of(kind, &found(99, None, None), fire_id, 4, Uuid::nil())
            else {
                panic!("the origin 99 of a {run} has no meaning");
            };
            assert_eq!(
                refused.to_string(),
                format!("{run} {fire_id} has the origin 99, outside its CHECK")
            );
        }
    }

    #[test]
    fn a_version_whose_run_limit_columns_do_not_fit_is_an_error_that_names_the_version() {
        for (scope, limit, text) in [
            (
                Some(1),
                None,
                "it has the run limit None with the scope Some(1)",
            ),
            (
                None,
                Some("lim"),
                "it has the run limit Some(\"lim\") with the scope None",
            ),
            (Some(9), Some("lim"), "holds the unknown code 9"),
            (
                Some(2),
                Some("lim"),
                "has no key field, and its scope is an input field",
            ),
        ] {
            let limit = limit.map(str::to_owned);
            let refused = declared_fire_limit("wf", 1, scope, limit, None, ("sched", b"{}"), None)
                .expect_err(text)
                .to_string();
            assert!(
                refused.contains("version 1 of workflow \"wf\""),
                "{refused}"
            );
            assert!(refused.contains(text), "{refused}");
        }
    }

    #[test]
    fn a_fire_declares_the_whole_or_creating_run_limit_and_keys_an_input_field_limit_from_the_stored_input(
    ) {
        use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;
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
        use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;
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
        use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;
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

    /// A noon in June 2026, on `day`.
    fn june(day: u32) -> DateTime<Utc> {
        chrono::NaiveDate::from_ymd_opt(2026, 6, day)
            .and_then(|date| date.and_hms_opt(12, 0, 0))
            .expect("a day in June")
            .and_utc()
    }

    /// The refusals of a task fire and of a workflow fire at `fire_time`,
    /// read at `db_now`, with a run of `class` that its id range did not take.
    /// `range_id` names the range when one holds the fire time.
    fn range_refusals(
        (fire_time, db_now): (DateTime<Utc>, DateTime<Utc>),
        class: RetentionClassMeta,
        range_id: Option<i32>,
    ) -> [FireFailure; 2] {
        // The class of another schedule, whose period ends at another time.
        let other_class = match class {
            RetentionClassMeta::Period { .. } => RetentionClassMeta::Forever,
            RetentionClassMeta::Forever => RetentionClassMeta::Period { leaf_days: 1 },
        };
        let fire = UnwrittenFire {
            schedule: "s",
            fire_time,
            db_now,
            class_id: 1,
            classes: &[(2, other_class), (1, class)],
        };
        let task = SendTaskError::IdRangeNotOpen {
            item_index: 0,
            retention_class_id: 1,
            range_id,
        };
        let workflow = StartWorkflowError::IdRangeNotOpen {
            item_index: 0,
            retention_class_id: 1,
            range_id,
        };
        [
            task_fire_failure(&fire, task),
            workflow_fire_failure(&fire, workflow),
        ]
    }

    /// Whether `failure` refuses the fire time for good and whether it says
    /// that the range is not open yet.
    fn closed_and_not_open(failure: &FireFailure) -> (bool, bool) {
        (
            matches!(failure, FireFailure::Refused(FireRefusal::IdRangeClosed)),
            matches!(failure, FireFailure::Refused(FireRefusal::IdRangeNotOpen)),
        )
    }

    /// 2026-06-10 and 2026-06-11 are the days 20,614 and 20,615 since the
    /// epoch: they share one leaf of two days.
    #[test]
    fn a_fire_whose_range_takes_no_run_is_refused_when_its_period_ended_and_waits_before() {
        let cases = [
            (june(10), 1, true),
            (june(11), 1, false),
            (june(12), 1, false),
            (june(9), 2, true),
            (june(10), 2, false),
        ];
        for (fire_time, leaf_days, period_ended) in cases {
            let class = RetentionClassMeta::Period { leaf_days };
            for range_id in [None, Some(4)] {
                for failure in range_refusals((fire_time, june(11)), class, range_id) {
                    assert_eq!(
                        closed_and_not_open(&failure),
                        (period_ended, !period_ended),
                        "{fire_time} in leaves of {leaf_days} days, range {range_id:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_fire_whose_run_is_kept_for_ever_waits_for_its_partition_on_every_day() {
        for fire_time in [june(1), june(11), june(12)] {
            let read = (fire_time, june(11));
            for failure in range_refusals(read, RetentionClassMeta::Forever, None) {
                assert_eq!(
                    closed_and_not_open(&failure),
                    (false, true),
                    "at {fire_time}"
                );
            }
        }
    }

    #[test]
    fn the_scheduler_defers_only_the_fire_whose_range_is_not_open_yet() {
        let refusals = [
            FireRefusal::IdRangeNotOpen,
            FireRefusal::IdRangeClosed,
            FireRefusal::RunLimitFull {
                limit_name: "lim".to_owned(),
            },
            FireRefusal::QueueNotServed,
            FireRefusal::ValueOverRegisteredLimit {
                actual_bytes: 2,
                limit_bytes: 1,
            },
        ];
        let decided = refusals.map(|refusal| match refusal.of_scheduler() {
            SlotFired::Refused(cause) => Some(cause),
            SlotFired::Deferred(_) => None,
            SlotFired::Fired { .. } | SlotFired::AlreadyFired { .. } => {
                panic!("a refusal made a run")
            }
        });
        assert_eq!(
            decided,
            [
                None,
                Some(ScheduleRefusalCause::IdRangeClosed),
                Some(ScheduleRefusalCause::RunLimitFull),
                Some(ScheduleRefusalCause::QueueNotServedForTaskMode),
                Some(ScheduleRefusalCause::ValueOverRegisteredLimit),
            ]
        );
    }
}
