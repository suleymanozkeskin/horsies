//! The schedule operations on the wire: v9 `schedules.create`, `change`,
//! `remove`, `pause`, `resume`, `fire`, `state` (the list of fires is in
//! `fires`).
//!
//! A definition crosses as v9 states it: the target with its task options,
//! the input in a value slot, the pattern as its JSON document, the time
//! zone, the catch-up, and the retention as days or forever. The build
//! resolves the retention to its registry id (the family is the target's) and
//! mints the command id.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::values::{
    build_refused, named, new_command_id, tag_of, tagged_object, CatchUp, DeadlineAfter, NameArgs,
    NamedCommandArgs, TAG,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, first_row, query_on};
use crate::broker::error::BrokerError;
use crate::broker::registries::{
    RetentionFamily, RetentionKind, MAX_PRIORITY, MIN_PRIORITY, RETENTION_PERIOD_MAXIMUM,
};
use crate::broker::schedules::{
    FiredRunTarget, ScheduleFireTime, ScheduleFiringState, ScheduleOwner, ScheduleTarget,
};
use crate::catalog::{DeployCode, InvalidCallCode};
use crate::client::Connected;
use crate::core::config::schedule::SchedulePattern;
use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::core::workflow::definition::{MAX_WORKFLOW_VERSION, MIN_WORKFLOW_VERSION};
use crate::db::{ParameterType, TypedStatement};
use crate::operations::commands::support::{open_pools, read_site};
use crate::operations::commands::types::{CommandEffect, CommandId, OperatorReason};
use crate::operations::commands::{
    ChangeSchedule, CreateSchedule, FireSchedule, PauseSchedule, ReadScheduleState, RemoveSchedule,
    ResumeSchedule, ScheduleCreateAnswer, ScheduleCreated, ScheduleDefinition, ScheduleFired,
    ScheduleStateRead,
};
use crate::operations::wire::families::sends::answers::u32_of;
use crate::operations::wire::operation::{
    built, BuildContext, BuildFailure, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::operations::wire::read::{read_member, ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::run::raise_unwritable;
use crate::operations::wire::scalars::{Int, SmallInt, Text, UserJson};
use crate::operations::wire::shape::{Presence, WireField, WireShape, WireType, WireVariant};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::operations::CoreOperation;
use crate::refusal::{
    CallField, Failure, NameKind, RefusalKind, RefusalOf, RegisteredName, RunId, SubjectTarget,
};
use crate::worker::scheduler::calculator::{
    canonical_pattern_text, parse_schedule_pattern, parse_timezone, SCHEDULE_TIMEZONE_MAX_BYTES,
    STORED_PATTERN_MAX_BYTES,
};
use crate::{wire_answer_rw, wire_choice, wire_request, wire_union_rw};

/// The largest count of missed fire times that a fire skipped.
const SKIPPED_MAXIMUM: i64 = u32::MAX as i64;

/// The priority of the runs of a task schedule: 1 to 100.
type Priority = SmallInt<MIN_PRIORITY, MAX_PRIORITY>;

/// The version that every fire of a workflow schedule starts.
type WorkflowVersionWire = SmallInt<MIN_WORKFLOW_VERSION, MAX_WORKFLOW_VERSION>;

/// The days of a retention class: 1 to 18,250.
type RetentionDays = SmallInt<1, RETENTION_PERIOD_MAXIMUM>;

/// What a schedule fires (v9 `target`, with the task options `priority` and
/// `deadline_after`, which only a task target has).
#[derive(Clone)]
pub struct ScheduleTargetArgs(pub ScheduleTarget);

impl WireShape for ScheduleTargetArgs {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "task",
                fields: &[
                    WireField {
                        name: "name",
                        ty: <RegisteredName as WireShape>::SHAPE,
                        presence: Presence::Required,
                    },
                    WireField {
                        name: "priority",
                        ty: <Option<Priority> as WireShape>::SHAPE,
                        presence: Presence::Optional,
                    },
                    WireField {
                        name: "deadline_after",
                        ty: <Option<DeadlineAfter> as WireShape>::SHAPE,
                        presence: Presence::Optional,
                    },
                ],
            },
            WireVariant {
                tag: "workflow",
                fields: &[
                    WireField {
                        name: "name",
                        ty: <RegisteredName as WireShape>::SHAPE,
                        presence: Presence::Required,
                    },
                    WireField {
                        name: "version",
                        ty: <WorkflowVersionWire as WireShape>::SHAPE,
                        presence: Presence::Required,
                    },
                ],
            },
        ],
    };
}

impl ReadWire for ScheduleTargetArgs {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let (tag, at) = tag_of(from)?;
        match tag {
            "task" => {
                from.only_members(&[TAG, "name", "priority", "deadline_after"])?;
                let name: RegisteredName = read_member(from, "name", CallField::Target)?;
                let priority: Option<Priority> =
                    read_member(from, "priority", CallField::Priority)?;
                let after: Option<DeadlineAfter> =
                    read_member(from, "deadline_after", CallField::StartWithin)?;
                Ok(Self(ScheduleTarget::Task {
                    task_name: name.as_str().to_owned(),
                    priority: priority.map(|priority| priority.0),
                    deadline_after: after.map(|after| after.0),
                }))
            }
            "workflow" => {
                from.only_members(&[TAG, "name", "version"])?;
                let name: RegisteredName = read_member(from, "name", CallField::Target)?;
                let version: WorkflowVersionWire =
                    read_member(from, "version", CallField::Version)?;
                Ok(Self(ScheduleTarget::Workflow {
                    workflow_name: name.as_str().to_owned(),
                    version: version.0,
                }))
            }
            _ => Err(at.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WriteWire for ScheduleTargetArgs {
    fn write(&self, out: &mut WireOut) -> Value {
        match &self.0 {
            ScheduleTarget::Task {
                task_name,
                priority,
                deadline_after,
            } => {
                let mut members = vec![("name", Value::String(task_name.clone()))];
                if let Some(priority) = priority {
                    members.push((
                        "priority",
                        SmallInt::<MIN_PRIORITY, MAX_PRIORITY>(*priority).write(out),
                    ));
                }
                if let Some(after) = deadline_after {
                    members.push(("deadline_after", DeadlineAfter(*after).write(out)));
                }
                tagged_object("task", members)
            }
            ScheduleTarget::Workflow {
                workflow_name,
                version,
            } => tagged_object(
                "workflow",
                vec![
                    ("name", Value::String(workflow_name.clone())),
                    (
                        "version",
                        SmallInt::<MIN_WORKFLOW_VERSION, MAX_WORKFLOW_VERSION>(*version).write(out),
                    ),
                ],
            ),
        }
    }
}

/// How long the runs that a fire makes are kept (v9 `Retention`): whole days
/// or forever.
#[derive(Clone, Copy)]
pub struct RetentionArgs(pub RetentionKind);

impl WireShape for RetentionArgs {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "days",
                fields: &[WireField {
                    name: "count",
                    ty: <RetentionDays as WireShape>::SHAPE,
                    presence: Presence::Required,
                }],
            },
            WireVariant {
                tag: "forever",
                fields: &[],
            },
        ],
    };
}

impl ReadWire for RetentionArgs {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let (tag, at) = tag_of(from)?;
        match tag {
            "days" => {
                from.only_members(&[TAG, "count"])?;
                let days: RetentionDays = read_member(from, "count", CallField::Retention)?;
                Ok(Self(RetentionKind::Period { days: days.0 }))
            }
            "forever" => {
                from.only_members(&[TAG])?;
                Ok(Self(RetentionKind::Forever))
            }
            _ => Err(at.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WriteWire for RetentionArgs {
    fn write(&self, out: &mut WireOut) -> Value {
        match self.0 {
            RetentionKind::Period { days } => tagged_object(
                "days",
                vec![(
                    "count",
                    SmallInt::<1, RETENTION_PERIOD_MAXIMUM>(days).write(out),
                )],
            ),
            RetentionKind::Forever => tagged_object("forever", Vec::new()),
        }
    }
}

/// The pattern of a schedule: its JSON document (`{"kind": "interval",
/// "every": "PT30S"}`), or a JSON text of the five-field crontab form
/// (`"0 * * * *"`, v9 `SchedulePattern.cron`). An expression has its own bound,
/// and the stored form of both is checked and bounded.
#[derive(Clone)]
pub struct PatternDocument(pub SchedulePattern);

impl WireShape for PatternDocument {
    const SHAPE: WireType = WireType::Document {
        name: "SchedulePattern",
        max_bytes: STORED_PATTERN_MAX_BYTES,
    };
}

impl ReadWire for PatternDocument {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let pattern = match from.json() {
            serde_json::Value::String(text) => parse_schedule_pattern(text)
                .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))?,
            document @ (serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_)) => {
                serde_json::from_value::<SchedulePattern>(document.clone()).map_err(|error| {
                    from.refuse(InvalidCallCode::TextFormMalformed, error.to_string())
                })?
            }
        };
        canonical_pattern_text(&pattern)
            .map(|_| Self(pattern))
            .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))
    }
}

impl WriteWire for PatternDocument {
    /// The JSON document of the pattern. The reader takes it back as it
    /// takes the document form.
    fn write(&self, _out: &mut WireOut) -> Value {
        match serde_json::to_value(&self.0) {
            Ok(document) => document,
            Err(_) => raise_unwritable(),
        }
    }
}

/// The IANA time zone of a schedule: 1 to 64 bytes, a zone that the
/// scheduler knows.
#[derive(Clone)]
pub struct TimezoneName(String);

impl TimezoneName {
    /// The time zone `name`.
    ///
    /// Errors: the refusal that the reader of the wire gives
    /// (`TIME_ZONE_MISSING`) for a name that is empty, above 64 bytes, or
    /// unknown to the scheduler.
    pub fn new(
        name: String,
    ) -> Result<Self, crate::worker::scheduler::calculator::InvalidTimezone> {
        parse_timezone(&name).map(|_| Self(name))
    }
}

impl WireShape for TimezoneName {
    const SHAPE: WireType = WireType::Text {
        max_bytes: SCHEDULE_TIMEZONE_MAX_BYTES,
    };
}

impl ReadWire for TimezoneName {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<SCHEDULE_TIMEZONE_MAX_BYTES>::read(from)?.0;
        match parse_timezone(&text) {
            Ok(_) => Ok(Self(text)),
            Err(error) => Err(from.refuse(InvalidCallCode::TimeZoneMissing, error.to_string())),
        }
    }
}

impl WriteWire for TimezoneName {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.clone())
    }
}

/// The arguments of `create` and `change`.
pub struct DefinitionArgs {
    pub name: RegisteredName,
    pub target: ScheduleTargetArgs,
    pub input: UserJson,
    pub pattern: PatternDocument,
    pub timezone: TimezoneName,
    pub catch_up: CatchUp,
    pub retention: Option<RetentionArgs>,
    pub reason: OperatorReason,
}

wire_request!(DefinitionArgs {
    name: RegisteredName => CallField::Name,
    target: ScheduleTargetArgs => CallField::Target,
    input: UserJson => CallField::Input,
    pattern: PatternDocument => CallField::Pattern,
    timezone: TimezoneName => CallField::Timezone,
    catch_up: CatchUp => CallField::CatchUp,
    retention: Option<RetentionArgs> => CallField::Retention,
    reason: OperatorReason => CallField::Reason,
});

/// The arguments of `fire`.
pub struct FireArgs {
    pub name: RegisteredName,
    pub fire_time: ScheduleFireTime,
    pub reason: OperatorReason,
}

wire_request!(FireArgs {
    name: RegisteredName => CallField::Name,
    fire_time: ScheduleFireTime => CallField::FireTime,
    reason: OperatorReason => CallField::Reason,
});

wire_choice!(ScheduleFiringState {
    ScheduleFiringState::Firing => "FIRING",
    ScheduleFiringState::Paused => "PAUSED",
});

wire_choice!(ScheduleOwner {
    ScheduleOwner::Code => "CODE",
    ScheduleOwner::Data => "DATA",
});

wire_union_rw!(ScheduleCreateAnswer, "kind", {
    ScheduleCreateAnswer::Created(created) => "created" {
        first_fire_at: DateTime<Utc> = created.first_fire_at,
        effect: CommandEffect = created.effect,
    } => ScheduleCreateAnswer::Created(ScheduleCreated { first_fire_at, effect }),
    ScheduleCreateAnswer::AlreadyCreated { next_fire_at } => "already_created" {
        next_fire_at: Option<DateTime<Utc>> = *next_fire_at,
    } => ScheduleCreateAnswer::AlreadyCreated { next_fire_at },
});

wire_union_rw!(FiredRunTarget, "kind", {
    FiredRunTarget::Task { task_name } => "task" {
        name: RegisteredName = RegisteredName::new(task_name.clone()).expect("a stored schedule target name fits its bound"),
    } => FiredRunTarget::Task { task_name: name.as_str().to_owned() },
    FiredRunTarget::DurableFunction { workflow_name, workflow_version } => "durable_function" {
        name: RegisteredName = RegisteredName::new(workflow_name.clone()).expect("a stored schedule target name fits its bound"),
        version: WorkflowVersionWire = SmallInt(*workflow_version),
    } => FiredRunTarget::DurableFunction {
        workflow_name: name.as_str().to_owned(),
        workflow_version: version.0,
    },
    FiredRunTarget::Graph { workflow_name, workflow_version } => "graph" {
        name: RegisteredName = RegisteredName::new(workflow_name.clone()).expect("a stored schedule target name fits its bound"),
        version: WorkflowVersionWire = SmallInt(*workflow_version),
    } => FiredRunTarget::Graph {
        workflow_name: name.as_str().to_owned(),
        workflow_version: version.0,
    },
});

wire_answer_rw!(ScheduleFired {
    fire_time: DateTime<Utc> = |answer| answer.fire_time,
    run: RunId = |answer| answer.run,
    target: FiredRunTarget = |answer| answer.target.clone(),
    skipped_before: Int<0, SKIPPED_MAXIMUM> = |answer| Int(i64::from(answer.skipped_before)),
    already_fired: bool = |answer| answer.already_fired,
    effect: CommandEffect = |answer| answer.effect,
} reads ScheduleFired {
    fire_time,
    run,
    target,
    skipped_before: u32_of(skipped_before),
    already_fired,
    effect,
});

wire_answer_rw!(ScheduleStateRead {
    state: ScheduleFiringState = |answer| answer.firing,
    owner: ScheduleOwner = |answer| answer.owner,
    target: Text<DEFINITION_NAME_MAX_BYTES> = |answer| Text(answer.target.clone()),
    next_fire_at: Option<DateTime<Utc>> = |answer| answer.next_fire_at,
} reads ScheduleStateRead { firing: state, owner, target: target.0, next_fire_at });

static RETENTION_CLASS_OF: TypedStatement = TypedStatement::new(
    "wire_schedule_retention_class",
    "SELECT retention_class_id FROM perennial.perennial_retention_classes \
     WHERE family = $1 AND kind = $2 AND period_days IS NOT DISTINCT FROM $3",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// The registry id of the retention class `kind` of `family`. Reads only.
///
/// Errors: `RETENTION_CLASS_NOT_REGISTERED` when no class has the family and
/// the retention; the failure of the read, at the read site of the call of
/// `O`.
async fn retention_class_id<O: CoreOperation>(
    connected: &Connected,
    family: RetentionFamily,
    kind: RetentionKind,
) -> Result<i16, Failure> {
    let site = read_site(O::CALL);
    let pools = open_pools(connected, &site)?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let family_code = family.as_i16();
    let kind_code = kind.code();
    let days = kind.period_days();
    let bound = RETENTION_CLASS_OF
        .bind()
        .value(&family_code)
        .value(&kind_code)
        .value(&days)
        .finish();
    let rows = async {
        let mut connection = checkout_batch(pool, &RETENTION_CLASS_OF, deadline).await?;
        Ok::<_, BrokerError>(
            query_on(&mut connection, connected.statement_log(), &bound, deadline).await?,
        )
    }
    .await
    .map_err(|error| error.failure(&site))?;
    match first_row(rows) {
        Some(row) => column(&row, &RETENTION_CLASS_OF, "retention_class_id")
            .map_err(|error| BrokerError::from(error).failure(&site)),
        None => Err(Failure::refused(
            RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
            &format!("no retention class of the family {family:?} keeps runs for {kind:?}"),
        )),
    }
}

/// The parts of `create` and `change` that the build makes.
struct BuiltDefinition {
    name: RegisteredName,
    definition: ScheduleDefinition,
    command_id: CommandId,
    reason: OperatorReason,
}

static TASK_TARGET_RETENTION: TypedStatement = TypedStatement::new(
    "wire_schedule_task_retention",
    "SELECT kind, retention_class_id FROM perennial.perennial_task_names WHERE name = $1",
    &[ParameterType::Text],
);

static WORKFLOW_TARGET_RETENTION: TypedStatement = TypedStatement::new(
    "wire_schedule_workflow_retention",
    "SELECT v.retention_class_id \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
     WHERE wf.name = $1 AND v.version = $2",
    &[ParameterType::Text, ParameterType::Int2],
);

/// The refusal of a schedule whose target cannot run: no worker registered it
/// as a queued task, or as a workflow with this version. The store of a
/// schedule gives the same code for the target of a call that names a
/// retention. Pure.
fn target_not_registered(detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::ScheduleTargetNotRegistered),
        detail,
    )
}

async fn task_target_retention_class_id<O: CoreOperation>(
    connected: &Connected,
    task_name: &str,
) -> Result<i16, Failure> {
    let site = read_site(O::CALL);
    let pools = open_pools(connected, &site)?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let name_text = task_name.to_owned();
    let bound = TASK_TARGET_RETENTION.bind().value(&name_text).finish();
    let rows = async {
        let mut connection = checkout_batch(pool, &TASK_TARGET_RETENTION, deadline).await?;
        Ok::<_, BrokerError>(
            query_on(&mut connection, connected.statement_log(), &bound, deadline).await?,
        )
    }
    .await
    .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(target_not_registered(&format!(
            "no worker registered the task {task_name}; a worker registers its definitions when it starts"
        )));
    };
    let kind: i16 = column(&row, &TASK_TARGET_RETENTION, "kind")
        .map_err(|error| BrokerError::from(error).failure(&site))?;
    if kind != 1 {
        return Err(target_not_registered(&format!(
            "task {task_name} is not a queued task"
        )));
    }
    let class_id: Option<i16> = column(&row, &TASK_TARGET_RETENTION, "retention_class_id")
        .map_err(|error| BrokerError::from(error).failure(&site))?;
    class_id.ok_or_else(|| {
        let task = format!("queued task {task_name:?}");
        BrokerError::from(ContractBreach::fact_missing(task, "retention class")).failure(&site)
    })
}

async fn workflow_target_retention_class_id<O: CoreOperation>(
    connected: &Connected,
    workflow_name: &str,
    version: i16,
) -> Result<i16, Failure> {
    let site = read_site(O::CALL);
    let pools = open_pools(connected, &site)?;
    let pool = pools.main();
    let deadline = pool.caller_work_deadline();
    let name_text = workflow_name.to_owned();
    let bound = WORKFLOW_TARGET_RETENTION
        .bind()
        .value(&name_text)
        .value(&version)
        .finish();
    let rows = async {
        let mut connection = checkout_batch(pool, &WORKFLOW_TARGET_RETENTION, deadline).await?;
        Ok::<_, BrokerError>(
            query_on(&mut connection, connected.statement_log(), &bound, deadline).await?,
        )
    }
    .await
    .map_err(|error| error.failure(&site))?;
    let Some(row) = first_row(rows) else {
        return Err(target_not_registered(&format!(
            "no worker registered version {version} of the workflow {workflow_name}; a worker registers its definitions when it starts"
        )));
    };
    column(&row, &WORKFLOW_TARGET_RETENTION, "retention_class_id")
        .map_err(|error| BrokerError::from(error).failure(&site))
}

async fn target_default_retention_class_id<O: CoreOperation>(
    connected: &Connected,
    target: &ScheduleTarget,
) -> Result<i16, Failure> {
    match target {
        ScheduleTarget::Task { task_name, .. } => {
            task_target_retention_class_id::<O>(connected, task_name).await
        }
        ScheduleTarget::Workflow {
            workflow_name,
            version,
        } => workflow_target_retention_class_id::<O>(connected, workflow_name, *version).await,
    }
}

/// The definition of `args` for the call of `O`, with its retention class id
/// and a new command id.
///
/// Errors: the refusal of the retention or of the command id, with the
/// schedule as its subject.
async fn definition_of<O: CoreOperation>(
    args: DefinitionArgs,
    context: &BuildContext<'_>,
) -> Result<BuiltDefinition, BuildFailure> {
    let subject = named(NameKind::Schedule, &args.name);
    let retention_class_id = match args.retention {
        Some(retention) => {
            let family = match &args.target.0 {
                ScheduleTarget::Task { .. } => RetentionFamily::Task,
                ScheduleTarget::Workflow { .. } => RetentionFamily::Workflow,
            };
            retention_class_id::<O>(context.connected, family, retention.0).await
        }
        None => target_default_retention_class_id::<O>(context.connected, &args.target.0).await,
    }
    .map_err(|failure| build_refused::<O>(subject.clone(), failure))?;
    let command_id = new_command_id::<O>(&subject, context).await?;
    Ok(BuiltDefinition {
        name: args.name,
        definition: ScheduleDefinition {
            pattern: args.pattern.0,
            timezone: args.timezone.0,
            target: args.target.0,
            plain_input: args.input.into_bytes(),
            retention_class_id,
            catch_up: args.catch_up.0,
        },
        command_id,
        reason: args.reason,
    })
}

impl WireOperation for CreateSchedule {
    const NAME: &'static str = "create_schedule";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = DefinitionArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Schedule, &request.name)
    }

    fn build<'a>(request: DefinitionArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let built = definition_of::<Self>(request, context).await?;
            Ok(CreateSchedule {
                name: built.name,
                definition: built.definition,
                command_id: built.command_id,
                reason: built.reason,
            })
        })
    }
}

impl WireOperation for ChangeSchedule {
    const NAME: &'static str = "change_schedule";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = DefinitionArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Schedule, &request.name)
    }

    fn build<'a>(request: DefinitionArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let built = definition_of::<Self>(request, context).await?;
            Ok(ChangeSchedule {
                name: built.name,
                definition: built.definition,
                command_id: built.command_id,
                reason: built.reason,
            })
        })
    }
}

/// States a command on one schedule whose arguments are its name and the
/// reason: `remove`, `pause`, `resume`.
macro_rules! named_schedule_command {
    ($op:ident, $name:literal) => {
        impl WireOperation for $op {
            const NAME: &'static str = $name;
            const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
            type Request = NamedCommandArgs;
            const KIND: WireCallKind = WireCallKind::Write;

            fn target_of(request: &Self::Request) -> SubjectTarget {
                SubjectTarget::named(NameKind::Schedule, &request.name)
            }

            fn build<'a>(
                request: NamedCommandArgs,
                context: &'a BuildContext<'a>,
            ) -> BuildFuture<'a, Self> {
                Box::pin(async move {
                    let subject = named(NameKind::Schedule, &request.name);
                    let command_id = new_command_id::<Self>(&subject, context).await?;
                    Ok($op {
                        name: request.name,
                        command_id,
                        reason: request.reason,
                    })
                })
            }
        }
    };
}

named_schedule_command!(RemoveSchedule, "remove_schedule");
named_schedule_command!(PauseSchedule, "pause_schedule");
named_schedule_command!(ResumeSchedule, "resume_schedule");

impl WireOperation for FireSchedule {
    const NAME: &'static str = "fire_schedule";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = FireArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Schedule, &request.name)
    }

    fn build<'a>(request: FireArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let subject = named(NameKind::Schedule, &request.name);
            let command_id = new_command_id::<Self>(&subject, context).await?;
            Ok(FireSchedule {
                name: request.name,
                fire_time: request.fire_time,
                command_id,
                reason: request.reason,
            })
        })
    }
}

impl WireOperation for ReadScheduleState {
    const NAME: &'static str = "read_schedule_state";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = NameArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Schedule, &request.name)
    }

    fn build<'a>(request: NameArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ReadScheduleState { name: request.name })
    }
}
