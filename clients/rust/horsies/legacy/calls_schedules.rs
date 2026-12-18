//! The calls of schedules at run time: create, change, remove, pause, resume, fire and the state.

use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use horsies_core::operations::commands::{
    ChangeSchedule, CreateSchedule, FireSchedule, PauseSchedule, ReadScheduleState, RemoveSchedule,
    ResumeSchedule,
};
use horsies_core::operations::wire::families::commands::{
    DefinitionArgs, FireArgs, NameArgs, NamedCommandArgs,
};
use serde_json::{json, Value};

use crate::app::*;
use crate::definitions::{Retention, SchedulePattern, ScheduleTarget};
use crate::link::Link;
use crate::refusal_map::{
    any_refusal_of_struct, refusal_of, refusal_of_repairable, AnyRefusal, FromAnyRefusal,
};
use crate::registry::{PatternData, Registry, ScheduleTargetKind};
use crate::repair;
use crate::results::*;
use crate::runs::*;
use crate::wire::{self, Args};

fn invalid<R: FromAnyRefusal>(invalid: InvalidCall) -> R {
    any_refusal_of_struct(AnyRefusal::InvalidCall(invalid))
}

fn retention_member(retention: Retention) -> Value {
    match retention.period_days() {
        None => json!({"kind": "forever"}),
        Some(days) => json!({"kind": "days", "count": days}),
    }
}

/// The request of a create or a change of a schedule.
#[allow(
    clippy::too_many_arguments,
    reason = "the arguments of the v9 calls create and change"
)]
fn definition_request(
    call: CallName,
    registry: &Registry,
    name: &str,
    target: &impl ScheduleTarget,
    pattern: &SchedulePattern,
    timezone: Tz,
    catch_up: u32,
    retention: Option<Retention>,
    deadline_after: Option<Duration>,
    priority: Option<u8>,
    reason: &str,
) -> Result<DefinitionArgs, InvalidCall> {
    let Some(target) = crate::definitions::sealed::Sealed::schedule_target(target) else {
        crate::link::defect(
            format!("{call:?}"),
            "a schedule target that is neither a task call nor a workflow call".to_owned(),
        )
    };
    if !target.forbidden_options.is_empty() {
        return Err(wire::invalid_call(
            call,
            InvalidCallCode::InputRefused,
            "target",
            format!(
                "schedule target call sets option(s) refused on schedules: {}",
                target.forbidden_options.join(", ")
            ),
        ));
    }
    let input = match &target.input {
        Ok(bytes) => bytes.clone(),
        Err(cause) => {
            return Err(wire::invalid_call(
                call,
                InvalidCallCode::InputRefused,
                "target",
                cause.clone(),
            ))
        }
    };
    let resolved_retention = retention.unwrap_or_else(|| match target.kind {
        ScheduleTargetKind::Task => registry
            .task(target.name)
            .map_or(Retention::forever(), |entry| entry.spec.retention),
        ScheduleTargetKind::Workflow => target
            .workflow_version
            .and_then(|v| registry.workflow(target.name, v))
            .or_else(|| registry.latest_workflow(target.name))
            .map_or(Retention::forever(), |entry| entry.retention()),
    });
    let target_member = match target.kind {
        ScheduleTargetKind::Task => {
            let mut members = serde_json::Map::new();
            members.insert("kind".to_owned(), json!("task"));
            members.insert("name".to_owned(), json!(target.name));
            if let Some(priority) = priority {
                members.insert("priority".to_owned(), json!(priority));
            }
            if let Some(after) = deadline_after {
                members.insert(
                    "deadline_after".to_owned(),
                    wire::duration_micros(call, "deadline_after", after)?,
                );
            }
            Value::Object(members)
        }
        ScheduleTargetKind::Workflow => {
            if deadline_after.is_some() || priority.is_some() {
                return Err(wire::invalid_call(
                    call,
                    InvalidCallCode::InputRefused,
                    if deadline_after.is_some() {
                        "deadline_after"
                    } else {
                        "priority"
                    },
                    "deadline_after and priority are task target options; the target is a workflow"
                        .to_owned(),
                ));
            }
            let version = target.workflow_version.unwrap_or(1);
            json!({"kind": "workflow", "name": target.name, "version": version})
        }
    };
    let pattern_member = match pattern.data() {
        PatternData::Document(text) => Value::String(text.clone()),
        PatternData::Invalid(reason) => {
            return Err(wire::invalid_call(
                call,
                InvalidCallCode::TextFormMalformed,
                "pattern",
                reason.clone(),
            ))
        }
    };
    Args::new()
        .plain("name", json!(name))
        .plain("target", target_member)
        .user_value("input", &input)
        .plain("pattern", pattern_member)
        .plain("timezone", json!(timezone.name()))
        .plain("catch_up", json!(catch_up))
        .plain("retention", retention_member(resolved_retention))
        .plain("reason", json!(reason))
        .read::<DefinitionArgs>(call)
}

fn created_repair(call: CallName) -> repair::Repair<ScheduleCreated> {
    repair::Repair::new(move |answer| match answer {
        horsies_core::operations::repeat::RepeatedAnswer::CreateSchedule(created) => {
            ScheduleCreated {
                first_fire_at: created.first_fire_at,
            }
        }
        other => crate::link::defect(
            format!("{call:?}"),
            format!("the repeat of the lost call answered another call: {other:?}"),
        ),
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "the arguments of the v9 call create"
)]
pub(crate) async fn create(
    link: &Link,
    registry: &Registry,
    name: &str,
    target: impl ScheduleTarget,
    pattern: SchedulePattern,
    timezone: Tz,
    catch_up: u32,
    retention: Option<Retention>,
    deadline_after: Option<Duration>,
    priority: Option<u8>,
    reason: &str,
) -> Result<ScheduleCreated, ScheduleCreateError> {
    let call = CallName::CreateSchedule;
    let request = match definition_request(
        call,
        registry,
        name,
        &target,
        &pattern,
        timezone,
        catch_up,
        retention,
        deadline_after,
        priority,
        reason,
    ) {
        Ok(request) => request,
        Err(refused) => return Err(invalid(refused)),
    };
    match link.run::<CreateSchedule>(request).await {
        Ok(created) => Ok(ScheduleCreated {
            first_fire_at: created.first_fire_at,
        }),
        Err(refusal) => Err(refusal_of_repairable(refusal, &created_repair(call))),
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the arguments of the v9 call change"
)]
pub(crate) async fn change(
    link: &Link,
    registry: &Registry,
    name: &str,
    target: impl ScheduleTarget,
    pattern: SchedulePattern,
    timezone: Tz,
    catch_up: u32,
    retention: Option<Retention>,
    deadline_after: Option<Duration>,
    priority: Option<u8>,
    reason: &str,
) -> Result<CommandApplied, ScheduleChangeError> {
    let call = CallName::ChangeSchedule;
    let request = match definition_request(
        call,
        registry,
        name,
        &target,
        &pattern,
        timezone,
        catch_up,
        retention,
        deadline_after,
        priority,
        reason,
    ) {
        Ok(request) => request,
        Err(refused) => return Err(invalid(refused)),
    };
    match link.run::<ChangeSchedule>(request).await {
        Ok(applied) => Ok(crate::convert::command_applied_of(applied)),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair::applied(call))),
    }
}

async fn named_command<O, E>(
    link: &Link,
    call: CallName,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, E>
where
    O: horsies_core::operations::wire::operation::WireOperation<
        Request = NamedCommandArgs,
        Answer = horsies_core::operations::commands::types::CommandApplied,
    >,
    E: FromAnyRefusal,
{
    let name = wire::registered_name(call, "name", name).map_err(invalid::<E>)?;
    let reason = wire::operator_reason(call, reason).map_err(invalid::<E>)?;
    match link.run::<O>(NamedCommandArgs { name, reason }).await {
        Ok(applied) => Ok(crate::convert::command_applied_of(applied)),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair::applied(call))),
    }
}

pub(crate) async fn remove(
    link: &Link,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, ScheduleChangeError> {
    named_command::<RemoveSchedule, ScheduleChangeError>(
        link,
        CallName::RemoveSchedule,
        name,
        reason,
    )
    .await
}

pub(crate) async fn pause(
    link: &Link,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, SchedulePauseError> {
    named_command::<PauseSchedule, SchedulePauseError>(link, CallName::PauseSchedule, name, reason)
        .await
}

pub(crate) async fn resume(
    link: &Link,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, SchedulePauseError> {
    named_command::<ResumeSchedule, SchedulePauseError>(
        link,
        CallName::ResumeSchedule,
        name,
        reason,
    )
    .await
}

fn fired_of(fired: horsies_core::operations::commands::ScheduleFired) -> FiredRun {
    FiredRun {
        fire_time: fired.fire_time,
        run: crate::refusal_map::run_id_of(fired.run),
        skipped_before: fired.skipped_before,
        already_fired: fired.already_fired,
    }
}

pub(crate) async fn fire(
    link: &Link,
    name: &str,
    fire_time: DateTime<Utc>,
    reason: &str,
) -> Result<FiredRun, ScheduleFireError> {
    let call = CallName::FireSchedule;
    let request = Args::new()
        .plain("name", json!(name))
        .typed("fire_time", &fire_time)
        .plain("reason", json!(reason))
        .read::<FireArgs>(call)
        .map_err(invalid::<ScheduleFireError>)?;
    let repair = repair::Repair::new(move |answer| match answer {
        horsies_core::operations::repeat::RepeatedAnswer::FireSchedule(fired) => fired_of(fired),
        other => crate::link::defect(
            format!("{call:?}"),
            format!("the repeat of the lost call answered another call: {other:?}"),
        ),
    });
    match link.run::<FireSchedule>(request).await {
        Ok(fired) => Ok(fired_of(fired)),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair)),
    }
}

pub(crate) async fn state(link: &Link, name: &str) -> Result<ScheduleState, ScheduleReadError> {
    let name = wire::registered_name(CallName::ScheduleState, "name", name)
        .map_err(invalid::<ScheduleReadError>)?;
    match link.run::<ReadScheduleState>(NameArgs { name }).await {
        Ok(read) => Ok(ScheduleState {
            state: match read.firing {
                horsies_core::operations::commands::ScheduleFiringState::Firing => {
                    ScheduleStateCode::Firing
                }
                horsies_core::operations::commands::ScheduleFiringState::Paused => {
                    ScheduleStateCode::Paused
                }
            },
            owner: match read.owner {
                horsies_core::operations::commands::ScheduleOwner::Code => ScheduleOwner::Code,
                horsies_core::operations::commands::ScheduleOwner::Data => ScheduleOwner::Data,
            },
            target: read.target,
            next_fire_at: read.next_fire_at,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn fires(
    link: &Link,
    name: &str,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    page: PageRequest,
) -> Result<Page<Fire>, ScheduleReadError> {
    use horsies_core::operations::commands::{
        ListScheduleFires, ScheduleFireEntryKind, ScheduleRefusalCause,
    };
    use horsies_core::operations::wire::families::commands::FiresArgs;

    let call = CallName::ScheduleFires;
    let mut args = Args::new()
        .plain("name", json!(name))
        .plain("page_size", json!(page.size));
    if let Some(after) = &page.after {
        args = args.plain("after", json!(after.as_text()));
    }
    if let Some(from_at) = from {
        args = args.typed("from_at", &from_at);
    }
    if let Some(to_at) = to {
        args = args.typed("to_at", &to_at);
    }
    let request = args
        .read::<FiresArgs>(call)
        .map_err(invalid::<ScheduleReadError>)?;
    match link.run::<ListScheduleFires>(request).await {
        Ok(page) => {
            let items = page
                .entries
                .into_iter()
                .map(|entry| {
                    let fire_time = entry.fire_time;
                    match entry.kind {
                        ScheduleFireEntryKind::FiredTaskRun {
                            task_run_id,
                            skipped_before,
                            ..
                        } => Fire::Fired(FiredRun {
                            fire_time,
                            run: RunId::Task(TaskRunId::of_core(
                                horsies_core::refusal::TaskRunId::new(task_run_id),
                            )),
                            skipped_before: crate::link::narrowed::<_, u32>(
                                "calls_schedules.rs",
                                skipped_before,
                            ),
                            already_fired: false,
                        }),
                        ScheduleFireEntryKind::FiredWorkflowRun {
                            workflow_run_id,
                            skipped_before,
                            ..
                        } => Fire::Fired(FiredRun {
                            fire_time,
                            run: RunId::Workflow(WorkflowRunId::of_core(
                                horsies_core::refusal::WorkflowRunId::new(workflow_run_id),
                            )),
                            skipped_before: crate::link::narrowed::<_, u32>(
                                "calls_schedules.rs",
                                skipped_before,
                            ),
                            already_fired: false,
                        }),
                        ScheduleFireEntryKind::Refused {
                            cause,
                            skipped_before,
                            ..
                        } => Fire::Refused(FireRefused {
                            fire_time,
                            code: match cause {
                                ScheduleRefusalCause::IdRangeClosed => {
                                    FireRefusalCode::IdRangeClosed
                                }
                                ScheduleRefusalCause::RunLimitFull => FireRefusalCode::RunLimitFull,
                                ScheduleRefusalCause::QueueNotServedForTaskMode => {
                                    FireRefusalCode::QueueNotServedForTaskMode
                                }
                                ScheduleRefusalCause::ValueOverRegisteredLimit => {
                                    FireRefusalCode::ValueOverRegisteredLimit
                                }
                                ScheduleRefusalCause::FireTimeHeldByAnotherRun => {
                                    FireRefusalCode::FireTimeTakenByAnotherRun
                                }
                            },
                            skipped_before: crate::link::narrowed::<_, u32>(
                                "calls_schedules.rs",
                                skipped_before,
                            ),
                        }),
                    }
                })
                .collect();
            let next_page = page
                .next_cursor
                .map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text())));
            Ok(Page { items, next_page })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}
