//! The schedule operations: create, change, remove, pause, resume and fire a
//! schedule, read its state, and list its fires.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use crate::broker::schedules::{
    create_data_schedule, fire_schedule_now_with_codec, get_schedule, list_fires, pause_schedule,
    remove_data_schedule, resume_schedule, update_data_schedule, CreateDataScheduleOutcome,
    CreateDataScheduleRequest, FireScheduleNowOutcome, FireScheduleNowRequest, FiredRun,
    FiredRunTarget, PauseScheduleOutcome, PauseScheduleRequest, RemoveDataScheduleOutcome,
    RemoveDataScheduleRequest, ResumeScheduleOutcome, ResumeScheduleRequest, ScheduleError,
    ScheduleFireTime, ScheduleFiresPage, ScheduleFiresPageRequest, ScheduleFiringState,
    ScheduleOwner, ScheduleTarget, UpdateDataScheduleOutcome, UpdateDataScheduleRequest,
};
use crate::catalog::{DeployCode, InvalidCallCode};
use crate::client::Connected;
use crate::core::config::schedule::SchedulePattern;
use crate::core::value_codec::{ValueCodecError, ValueCodecRefusalClass};
use crate::operations::commands::lost::{member, LostCommandName};
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{
    command_record, command_site, invalid_call, open_pools, page_field, read_site,
    record_lost_to_retention,
};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason,
};
use crate::operations::{
    sealed, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, NameKind, NamedTarget,
    RefusalCode, RefusalKind, RefusalOf, RegisteredName, RunId, StoredWhat, SubjectTarget,
    TaskRunId, WorkflowRunId,
};
use crate::worker::scheduler::calculator::initial_next_fire_at;

fn schedule_target(name: &RegisteredName) -> SubjectTarget {
    SubjectTarget::Named(NamedTarget {
        kind: NameKind::Schedule,
        name: name.clone(),
    })
}

fn run_of(run: FiredRun) -> RunId {
    match run {
        FiredRun::Task { task_run_id } => RunId::Task(TaskRunId::new(task_run_id)),
        FiredRun::Workflow { workflow_run_id } => {
            RunId::Workflow(WorkflowRunId::new(workflow_run_id))
        }
    }
}

fn typed_value_refused() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::TypedValueRefusedByBroker,
        },
        CoreComponent::Conversion,
    )
}

fn row_shape_corrupt() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

/// The refusal of a value codec that the schedule input meets.
fn codec_failure(error: &ValueCodecError) -> Failure {
    let detail = error.to_string();
    match error.refusal_class() {
        ValueCodecRefusalClass::Deploy(code) => {
            Failure::refused(RefusalKind::Deploy(code), &detail)
        }
        ValueCodecRefusalClass::Erased | ValueCodecRefusalClass::BoundExceeded => {
            invalid_call(InvalidCallCode::ValueTooLarge, CallField::Input, &detail)
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one arm for each of the 32 variants of ScheduleError: a table"
)]
impl RefusalOf for ScheduleError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            ScheduleError::InvalidScheduleName { .. }
            | ScheduleError::InvalidOperatorReason { .. }
            | ScheduleError::InvalidCommandId { .. } => typed_value_refused(),
            ScheduleError::DuplicateScheduleName { .. }
            | ScheduleError::ScheduleNameOwnedByData { .. }
            | ScheduleError::ScheduleNameOwnedByOtherSet { .. } => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::CodeScheduleSyncRefusalInScheduleCommand,
                },
                CoreComponent::Conversion,
            ),
            ScheduleError::InvalidPattern { .. } => invalid_call(
                InvalidCallCode::TextFormMalformed,
                CallField::Pattern,
                &detail,
            ),
            ScheduleError::InvalidTimezone { .. } => invalid_call(
                InvalidCallCode::TimeZoneMissing,
                CallField::Timezone,
                &detail,
            ),
            ScheduleError::InvalidCatchUp { .. } => invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::CatchUp,
                &detail,
            ),
            ScheduleError::InvalidPriority { .. } => invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::Priority,
                &detail,
            ),
            ScheduleError::InvalidRetentionClassId { .. } => invalid_call(
                InvalidCallCode::CountOutOfRange,
                CallField::Retention,
                &detail,
            ),
            ScheduleError::NoComputableNextFire { .. } => {
                invalid_call(InvalidCallCode::InputRefused, CallField::Pattern, &detail)
            }
            ScheduleError::ScheduleNotRegistered { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::ScheduleNotRegistered),
                &detail,
            ),
            ScheduleError::ScheduleWasRemoved { .. } => {
                Failure::refused(RefusalKind::ScheduleWasRemoved, &detail)
            }
            ScheduleError::ScheduleOwnedByCode { .. } => {
                Failure::refused(RefusalKind::ScheduleOwnedByCode, &detail)
            }
            ScheduleError::ScheduleNameTaken { .. } => {
                Failure::refused(RefusalKind::ScheduleNameTaken, &detail)
            }
            ScheduleError::ScheduleTargetNotRegistered { .. }
            | ScheduleError::ScheduleTargetNotQueued { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::ScheduleTargetNotRegistered),
                &detail,
            ),
            ScheduleError::RetentionClassNotRegistered { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered),
                &detail,
            ),
            ScheduleError::ClusterSettingsNotRegistered => Failure::refused(
                RefusalKind::Deploy(DeployCode::ClusterSettingsNotRegistered),
                &detail,
            ),
            ScheduleError::ValueOverRegisteredLimit { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit),
                &detail,
            ),
            ScheduleError::NotAFireTimeOfPattern { .. } => invalid_call(
                InvalidCallCode::NotAFireTimeOfPattern,
                CallField::FireTime,
                &detail,
            ),
            ScheduleError::FireTimeTakenByAnotherRun { existing_run, .. } => Failure::refused(
                RefusalKind::FireTimeTakenByAnotherRun {
                    run: run_of(existing_run),
                },
                &detail,
            ),
            ScheduleError::IdRangeClosed { .. } => {
                Failure::refused(RefusalKind::IdRangeClosed, &detail)
            }
            ScheduleError::IdRangeNotOpen { .. } => Failure::refused(
                RefusalKind::Transient(crate::catalog::TransientCode::IdRangeNotOpen),
                &detail,
            ),
            ScheduleError::RunLimitFull {
                ref limit_name,
                max_open,
                ..
            } => run_limit_full(limit_name, max_open, &detail),
            ScheduleError::QueueNotServedForTaskMode { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::QueueNotServedForTaskMode),
                &detail,
            ),
            ScheduleError::CommandIdReused { .. } => {
                Failure::refused(RefusalKind::CommandIdReused, &detail)
            }
            ScheduleError::RequestRecordLostToRetention { .. } => {
                record_lost_to_retention(None, &detail)
            }
            ScheduleError::InputFieldRunLimitNotSupported { .. } => {
                invalid_call(InvalidCallCode::InputRefused, CallField::Target, &detail)
            }
            ScheduleError::InvalidInput { .. }
            | ScheduleError::InputFieldRunLimitKeyMissing { .. }
            | ScheduleError::InputFieldRunLimitKeyNotCanonical { .. } => {
                invalid_call(InvalidCallCode::InputRefused, CallField::Input, &detail)
            }
            ScheduleError::Page(page) => {
                invalid_call(page.invalid_call_code(), page_field(&page), &detail)
            }
            ScheduleError::Codec(codec) => codec_failure(&codec),
            ScheduleError::OutcomeUnknown { source, .. } => source.failure(site),
            ScheduleError::Broker(broker) => broker.failure(site),
        }
    }
}

fn run_limit_full(limit_name: &str, max_open: i32, detail: &str) -> Failure {
    let limit = RegisteredName::new(limit_name.to_owned());
    let max_open = u32::try_from(max_open);
    match (limit, max_open) {
        (Ok(limit), Ok(max_open)) => {
            Failure::refused(RefusalKind::RunLimitFull { limit, max_open }, detail)
        }
        (Err(_), _) | (_, Err(_)) => row_shape_corrupt(),
    }
}

/// What a schedule does when it fires, and when.
#[derive(Debug, Clone)]
pub struct ScheduleDefinition {
    pub pattern: SchedulePattern,
    pub timezone: String,
    pub target: ScheduleTarget,
    /// The canonical input bytes, before the value codec.
    pub plain_input: Vec<u8>,
    /// The registry id of the retention class of the runs that a fire makes.
    pub retention_class_id: i16,
    /// The newest missed fire times that a catch-up fires: at least 1.
    pub catch_up: i32,
}

impl ScheduleDefinition {
    /// The definition as the text of a lost call holds it.
    fn fields(
        &self,
        name: &RegisteredName,
        command_id: CommandId,
        reason: &OperatorReason,
    ) -> Value {
        let input: String = self
            .plain_input
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let target = match &self.target {
            ScheduleTarget::Task {
                task_name,
                priority,
                deadline_after,
            } => json!({
                member::TASK: task_name,
                member::PRIORITY: priority,
                member::DEADLINE_AFTER_MICROSECONDS: deadline_after.map(|after| after.micros().to_string()),
            }),
            ScheduleTarget::Workflow {
                workflow_name,
                version,
            } => {
                json!({ member::WORKFLOW: workflow_name, member::WORKFLOW_VERSION: version })
            }
        };
        json!({
            member::NAME: name.as_str(),
            member::COMMAND_ID: command_id.uuid(),
            member::REASON: reason.as_str(),
            member::PATTERN: serde_json::to_value(&self.pattern).unwrap_or(Value::Null),
            member::TIMEZONE: self.timezone,
            member::TARGET: target,
            member::INPUT_HEX: input,
            member::RETENTION_CLASS_ID: self.retention_class_id,
            member::CATCH_UP: self.catch_up,
        })
    }
}

fn name_fields(name: &RegisteredName, command_id: CommandId, reason: &OperatorReason) -> Value {
    json!({
        member::NAME: name.as_str(),
        member::COMMAND_ID: command_id.uuid(),
        member::REASON: reason.as_str(),
    })
}

/// What `create` answers: v9 `ScheduleCreated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleCreated {
    pub first_fire_at: DateTime<Utc>,
    pub effect: CommandEffect,
}

/// Creates a data-owned schedule.
#[derive(Debug, Clone)]
pub struct CreateSchedule {
    pub name: RegisteredName,
    pub definition: ScheduleDefinition,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for CreateSchedule {}

impl CoreOperation for CreateSchedule {
    const CALL: CallName = CallName::CreateSchedule;
    const REFUSALS: &'static [RefusalCode] =
        refusal_set!(INFRASTRUCTURE_CODES; ScheduleNameTaken, OutcomeUnknown, CommandIdReused);
    type Answer = ScheduleCreated;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::CreateSchedule.as_str(),
            self.definition
                .fields(&self.name, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ScheduleCreated> {
        Box::pin(self.create(on))
    }
}

impl CreateSchedule {
    async fn create(self, on: &Connected) -> Result<ScheduleCreated, Failure> {
        let site = command_site(Self::CALL, self.lost_reply());
        let pools = open_pools(on, &site)?;
        let request = CreateDataScheduleRequest {
            name: self.name.as_str().to_owned(),
            command_id: self.command_id.uuid(),
            operator_reason: self.reason.as_str().to_owned(),
            pattern: self.definition.pattern.clone(),
            timezone: self.definition.timezone.clone(),
            target: self.definition.target.clone(),
            plain_input: self.definition.plain_input.clone(),
            retention_class_id: self.definition.retention_class_id,
            catch_up: self.definition.catch_up,
        };
        let outcome = create_data_schedule(
            pools.main(),
            on.statement_log(),
            &request,
            Some(on.codec().as_ref()),
        )
        .await
        .map_err(|error| error.failure(&site))?;
        match outcome {
            CreateDataScheduleOutcome::Applied { next_fire_at, .. } => Ok(ScheduleCreated {
                first_fire_at: next_fire_at,
                effect: CommandEffect::Applied,
            }),
            CreateDataScheduleOutcome::AlreadyApplied { applied_at, .. } => {
                let first = initial_next_fire_at(
                    &self.definition.pattern,
                    applied_at,
                    &self.definition.timezone,
                );
                match first {
                    Ok(Some(first_fire_at)) => Ok(ScheduleCreated {
                        first_fire_at,
                        effect: CommandEffect::AlreadyApplied,
                    }),
                    Ok(None) | Err(_) => Err(row_shape_corrupt()),
                }
            }
        }
    }
}

fn applied(applied_at: DateTime<Utc>, effect: CommandEffect) -> CommandApplied {
    CommandApplied::of_effect(effect, applied_at)
}

/// Changes a data-owned schedule.
#[derive(Debug, Clone)]
pub struct ChangeSchedule {
    pub name: RegisteredName,
    pub definition: ScheduleDefinition,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for ChangeSchedule {}

impl CoreOperation for ChangeSchedule {
    const CALL: CallName = CallName::ChangeSchedule;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; ScheduleOwnedByCode, ScheduleWasRemoved, OutcomeUnknown, CommandIdReused);
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::ChangeSchedule.as_str(),
            self.definition
                .fields(&self.name, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = UpdateDataScheduleRequest {
                name: self.name.as_str().to_owned(),
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
                pattern: self.definition.pattern.clone(),
                timezone: self.definition.timezone.clone(),
                target: self.definition.target.clone(),
                plain_input: self.definition.plain_input.clone(),
                retention_class_id: self.definition.retention_class_id,
                catch_up: self.definition.catch_up,
            };
            let outcome = update_data_schedule(
                pools.main(),
                on.statement_log(),
                &request,
                Some(on.codec().as_ref()),
            )
            .await
            .map_err(|error| error.failure(&site))?;
            Ok(match outcome {
                UpdateDataScheduleOutcome::Applied { applied_at, .. } => {
                    applied(applied_at, CommandEffect::Applied)
                }
                UpdateDataScheduleOutcome::AlreadyApplied { applied_at, .. } => {
                    applied(applied_at, CommandEffect::AlreadyApplied)
                }
            })
        })
    }
}

/// Removes a data-owned schedule: its fire records and its runs stay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveSchedule {
    pub name: RegisteredName,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for RemoveSchedule {}

impl CoreOperation for RemoveSchedule {
    const CALL: CallName = CallName::RemoveSchedule;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; ScheduleOwnedByCode, ScheduleWasRemoved, OutcomeUnknown, CommandIdReused);
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::RemoveSchedule.as_str(),
            name_fields(&self.name, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = RemoveDataScheduleRequest {
                name: self.name.as_str().to_owned(),
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = remove_data_schedule(pools.main(), on.statement_log(), &request)
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(match outcome {
                RemoveDataScheduleOutcome::Applied { removed_at, .. } => {
                    applied(removed_at, CommandEffect::Applied)
                }
                RemoveDataScheduleOutcome::AlreadyApplied { applied_at, .. } => {
                    applied(applied_at, CommandEffect::AlreadyApplied)
                }
            })
        })
    }
}

/// Pauses a schedule: it fires nothing until it is resumed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseSchedule {
    pub name: RegisteredName,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for PauseSchedule {}

impl CoreOperation for PauseSchedule {
    const CALL: CallName = CallName::PauseSchedule;
    const REFUSALS: &'static [RefusalCode] =
        refusal_set!(INFRASTRUCTURE_CODES; ScheduleWasRemoved, OutcomeUnknown, CommandIdReused);
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::PauseSchedule.as_str(),
            name_fields(&self.name, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = PauseScheduleRequest {
                name: self.name.as_str().to_owned(),
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = pause_schedule(pools.main(), on.statement_log(), &request)
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(match outcome {
                PauseScheduleOutcome::Applied { paused_at, .. } => {
                    applied(paused_at, CommandEffect::Applied)
                }
                PauseScheduleOutcome::AlreadyApplied { applied_at, .. } => {
                    applied(applied_at, CommandEffect::AlreadyApplied)
                }
                PauseScheduleOutcome::AlreadyInTargetState { paused_at, .. } => {
                    applied(paused_at, CommandEffect::AlreadyInTargetState)
                }
            })
        })
    }
}

/// Resumes a paused schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeSchedule {
    pub name: RegisteredName,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for ResumeSchedule {}

impl CoreOperation for ResumeSchedule {
    const CALL: CallName = CallName::ResumeSchedule;
    const REFUSALS: &'static [RefusalCode] =
        refusal_set!(INFRASTRUCTURE_CODES; ScheduleWasRemoved, OutcomeUnknown, CommandIdReused);
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::ResumeSchedule.as_str(),
            name_fields(&self.name, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = ResumeScheduleRequest {
                name: self.name.as_str().to_owned(),
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = resume_schedule(pools.main(), on.statement_log(), &request)
                .await
                .map_err(|error| error.failure(&site))?;
            match outcome {
                ResumeScheduleOutcome::Applied { resumed_at, .. } => {
                    Ok(applied(resumed_at, CommandEffect::Applied))
                }
                ResumeScheduleOutcome::AlreadyApplied { applied_at, .. } => {
                    Ok(applied(applied_at, CommandEffect::AlreadyApplied))
                }
                ResumeScheduleOutcome::AlreadyInTargetState { .. } => {
                    let at =
                        crate::operations::commands::support::no_op_time(on, &pools, &site).await?;
                    Ok(applied(at, CommandEffect::AlreadyInTargetState))
                }
            }
        })
    }
}

/// What a manual fire answers: v9 `FiredRun`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFired {
    pub fire_time: DateTime<Utc>,
    pub run: RunId,
    /// The typed target of the run that fired.
    pub target: FiredRunTarget,
    /// Missed fire times beyond the catch-up. A manual fire skips none.
    pub skipped_before: u32,
    /// The fire time had fired before: this call made no run.
    pub already_fired: bool,
    pub effect: CommandEffect,
}

/// Fires one fire time of a schedule by hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FireSchedule {
    pub name: RegisteredName,
    pub fire_time: ScheduleFireTime,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for FireSchedule {}

impl CoreOperation for FireSchedule {
    const CALL: CallName = CallName::FireSchedule;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(
        INFRASTRUCTURE_CODES;
        FireTimeTakenByAnotherRun, RunLimitFull, IdRangeClosed, IdRangeNotOpen, ScheduleWasRemoved, OutcomeUnknown,
        CommandIdReused
    );
    type Answer = ScheduleFired;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        let mut fields = name_fields(&self.name, self.command_id, &self.reason);
        fields[member::FIRE_TIME_MICROSECONDS] =
            json!(self.fire_time.get().timestamp_micros().to_string());
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::FireSchedule.as_str(),
            fields,
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, ScheduleFired> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = FireScheduleNowRequest {
                name: self.name.as_str().to_owned(),
                fire_time: self.fire_time,
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = fire_schedule_now_with_codec(
                pools.main(),
                on.statement_log(),
                Some(&pools),
                &request,
                Some(on.codec().as_ref()),
            )
            .await
            .map_err(|error| error.failure(&site))?;
            let fired = |run, target, already_fired, effect| ScheduleFired {
                fire_time: self.fire_time.get(),
                run: run_of(run),
                target,
                skipped_before: 0,
                already_fired,
                effect,
            };
            Ok(match outcome {
                FireScheduleNowOutcome::Fired { run, target, .. } => {
                    fired(run, target, false, CommandEffect::Applied)
                }
                FireScheduleNowOutcome::AlreadyApplied { run, target, .. } => {
                    fired(run, target, false, CommandEffect::AlreadyApplied)
                }
                FireScheduleNowOutcome::AlreadyFired { run, target, .. } => {
                    fired(run, target, true, CommandEffect::AlreadyInTargetState)
                }
            })
        })
    }
}

/// The state of a schedule: v9 `ScheduleState`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleStateRead {
    pub firing: ScheduleFiringState,
    pub owner: ScheduleOwner,
    /// The name of the task or the workflow that the schedule fires.
    pub target: String,
    /// The next fire time of a firing schedule; none while it is paused.
    pub next_fire_at: Option<DateTime<Utc>>,
}

/// Reads the state of a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadScheduleState {
    pub name: RegisteredName,
}

impl sealed::Sealed for ReadScheduleState {}

impl CoreOperation for ReadScheduleState {
    const CALL: CallName = CallName::ScheduleState;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; ScheduleWasRemoved);
    type Answer = ScheduleStateRead;

    fn target(&self) -> SubjectTarget {
        schedule_target(&self.name)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, ScheduleStateRead> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let record = get_schedule(pools.main(), on.statement_log(), self.name.as_str())
                .await
                .map_err(|error| error.failure(&site))?;
            let target = match record.target {
                ScheduleTarget::Task { task_name, .. } => task_name,
                ScheduleTarget::Workflow { workflow_name, .. } => workflow_name,
            };
            let next_fire_at = match record.firing_state {
                ScheduleFiringState::Firing => Some(record.next_fire_at),
                ScheduleFiringState::Paused => None,
            };
            Ok(ScheduleStateRead {
                firing: record.firing_state,
                owner: record.owner,
                target,
                next_fire_at,
            })
        })
    }
}

/// Lists the fire history of a schedule, newest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListScheduleFires {
    pub request: ScheduleFiresPageRequest,
}

impl sealed::Sealed for ListScheduleFires {}

impl CoreOperation for ListScheduleFires {
    const CALL: CallName = CallName::ScheduleFires;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; ScheduleWasRemoved);
    type Answer = ScheduleFiresPage;

    fn target(&self) -> SubjectTarget {
        match RegisteredName::new(self.request.schedule_name.clone()) {
            Ok(name) => schedule_target(&name),
            Err(_) => SubjectTarget::NoTarget,
        }
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, ScheduleFiresPage> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            list_fires(pools.main(), on.statement_log(), &self.request)
                .await
                .map_err(|error| error.failure(&site))
        })
    }
}
