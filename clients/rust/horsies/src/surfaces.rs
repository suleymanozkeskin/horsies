//! The calls of the sub-surfaces of the shared: schedules, the event feed and the operator calls (run lists, workers,
//! registered workflows, the database time, health, the live check, the replay test, notices and the web UI). Each
//! builds its request, runs it through the [`Link`](crate::link::Link) and maps the answer and the refusal to the v10
//! facts. Queues and run limits are in [`commands`](crate::commands).

use std::time::Duration;

use chrono::{DateTime, Utc};
use horsies_core::operations::commands::types::VersionNumber;
use horsies_core::operations::commands::{
    ChangeSchedule, CreateSchedule, FireSchedule, FiredRunTarget, ListScheduleFires, PauseSchedule,
    ReadScheduleState, RemoveSchedule, ResumeSchedule, ScheduleCreateAnswer, ScheduleFireEntryKind,
    ScheduleFired, ScheduleRefusalCause,
};
use horsies_core::operations::ops::public_runs::PublicRunSummary;
use horsies_core::operations::ops::{
    DrainWorker, ListRuns, NotCompletedEnd, OpenTaskState, ReadDatabaseTime,
    ReadRegisteredWorkflow, RunFilter as CoreRunFilter, RunForm as CoreRunForm, RunListCursor,
    RunPageScan, RunState, RunSubject, RunsBefore, TaskRunScope, TaskTarget, WorkflowRunScope,
    WorkflowTarget,
};
use horsies_core::operations::wire::families::commands::{
    DefinitionArgs, FireArgs, FiresArgs, NameArgs, NamedCommandArgs,
};
use horsies_core::operations::wire::families::feed_ops::{
    DrainWorkerRequest, ListRunsRequest, ReasonWire, RegisteredWorkflowRequest, VersionWire,
};
use serde_json::{Value, json};

use crate::calls::reason_of_invalid;
use crate::client::{ClientShared, PageRequest, RunFilter};
use crate::code_sets::*;
use crate::commands::command_error;
use crate::definitions::{Retention, Schedule};
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, RefusalForm, any_refusal, from_any, refusal_of};
use crate::registry::{CodeScheduleEntry, ListKind, PatternData, Registry, ScheduleTargetKind};
use crate::runs::*;
use crate::state_map::{
    command_applied_of, quarantine_of, task_run_of, version_of, workflow_run_of,
};
use crate::wire::{self, Args};

// ---------------------------------------------------------------------------------------------------------------------
// Schedules
// ---------------------------------------------------------------------------------------------------------------------

fn retention_member(retention: Retention) -> Value {
    match retention.period_days() {
        None => json!({"kind": "forever"}),
        Some(days) => json!({"kind": "days", "count": days}),
    }
}

/// The request of a create or a change of a schedule.
fn definition_request(
    call: CallName,
    registry: &Registry,
    entry: &CodeScheduleEntry,
    reason: &str,
) -> Result<DefinitionArgs, InvalidCall> {
    let target = &entry.target;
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
            ));
        }
    };
    let explicit_retention = entry.retention.or_else(|| match target.kind {
        ScheduleTargetKind::Task => registry
            .task(target.name)
            .and_then(|found| found.spec.retention.explicit()),
        ScheduleTargetKind::Workflow => target
            .workflow_version
            .and_then(|version| registry.workflow(target.name, version))
            .or_else(|| registry.latest_workflow(target.name))
            .and_then(|found| found.declared_retention().explicit()),
    });
    let target_member = match target.kind {
        ScheduleTargetKind::Task => {
            let mut members = serde_json::Map::new();
            members.insert("kind".to_owned(), json!("task"));
            members.insert("name".to_owned(), json!(target.name));
            if let Some(priority) = entry.priority {
                members.insert("priority".to_owned(), json!(priority));
            }
            if let Some(after) = entry.deadline_after {
                members.insert(
                    "deadline_after".to_owned(),
                    wire::duration_micros(call, "deadline_after", after)?,
                );
            }
            Value::Object(members)
        }
        ScheduleTargetKind::Workflow => {
            if entry.deadline_after.is_some() || entry.priority.is_some() {
                return Err(wire::invalid_call(
                    call,
                    InvalidCallCode::InputRefused,
                    if entry.deadline_after.is_some() {
                        "deadline_after"
                    } else {
                        "priority"
                    },
                    "deadline_after and priority are task target options; the target is a workflow",
                ));
            }
            json!({"kind": "workflow", "name": target.name, "version": target.workflow_version.unwrap_or(1)})
        }
    };
    let pattern_member = match &entry.pattern {
        PatternData::Document(text) => Value::String(text.clone()),
        PatternData::Invalid(reason) => {
            return Err(wire::invalid_call(
                call,
                InvalidCallCode::TextFormMalformed,
                "pattern",
                reason.clone(),
            ));
        }
    };
    let mut args = Args::new()
        .plain("name", json!(entry.name))
        .plain("target", target_member)
        .user_value("input", &input)
        .plain("pattern", pattern_member)
        .plain("timezone", json!(entry.timezone.name()))
        .plain("catch_up", json!(entry.catch_up))
        .plain("reason", json!(reason));
    if let Some(retention) = explicit_retention {
        args = args.plain("retention", retention_member(retention));
    }
    args.read::<DefinitionArgs>(call)
}

/// `Schedules::create`.
pub(crate) async fn schedule_create(
    shared: &ClientShared,
    schedule: Schedule,
    reason: &str,
) -> ScheduleCreateOutcome {
    let call = CallName::CreateSchedule;
    let entry = schedule.into_entry();
    let request = match definition_request(call, &shared.registry, &entry, reason) {
        Ok(request) => request,
        Err(invalid) => {
            return ScheduleCreateOutcome::ScheduleNotCreated(reason_of_invalid(invalid));
        }
    };
    match shared.link.run::<CreateSchedule>(request).await {
        Ok(ScheduleCreateAnswer::Created(created)) => ScheduleCreateOutcome::ScheduleCreated {
            name: entry.name,
            first_fire_at: created.first_fire_at,
        },
        Ok(ScheduleCreateAnswer::AlreadyCreated { next_fire_at }) => {
            ScheduleCreateOutcome::ScheduleAlreadyCreated {
                name: entry.name,
                next_fire_at,
            }
        }
        Err(refusal) => create_result(refusal),
    }
}

/// THE PLACE of `MaybeScheduleCreated` (and of the fact `ScheduleNameTaken`): the core refusal of a schedule create as the
/// outcome of `create`.
fn create_result(refusal: horsies_core::refusal::Refusal) -> ScheduleCreateOutcome {
    create_result_of(any_refusal(refusal))
}

fn create_result_of(any: AnyRefusal) -> ScheduleCreateOutcome {
    match any.form() {
        RefusalForm::ScheduleNameTaken => ScheduleCreateOutcome::ScheduleNameTaken,
        RefusalForm::LostReplyReadsTheState(reply) => {
            ScheduleCreateOutcome::MaybeScheduleCreated(MaybeScheduleCreated { reason: reply })
        }
        RefusalForm::LostReplyRepeatable { reply, .. } => {
            crate::commands::another_repair("schedules.create", reply.retry())
        }
        RefusalForm::LostReplySameCall(reply) => {
            crate::commands::another_repair("schedules.create", reply.retry())
        }
        other @ (RefusalForm::KeyConflict { .. }
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => {
            ScheduleCreateOutcome::ScheduleNotCreated(from_any(other.into()))
        }
    }
}

/// `Schedules::change`.
pub(crate) async fn schedule_change(
    shared: &ClientShared,
    schedule: Schedule,
    reason: &str,
) -> CommandOutcome<ScheduleChangeReason> {
    let call = CallName::ChangeSchedule;
    let entry = schedule.into_entry();
    let request = match definition_request(call, &shared.registry, &entry, reason) {
        Ok(request) => request,
        Err(invalid) => return CommandOutcome::NotApplied(reason_of_invalid(invalid)),
    };
    match shared.link.run::<ChangeSchedule>(request).await {
        Ok(applied) => command_applied_of(applied).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

async fn named_command<O, N: crate::refusal_map::FromAnyRefusal>(
    shared: &ClientShared,
    call: CallName,
    name: &str,
    reason: &str,
) -> CommandOutcome<N>
where
    O: horsies_core::operations::wire::operation::WireOperation<
            Request = NamedCommandArgs,
            Answer = horsies_core::operations::commands::types::CommandApplied,
        >,
{
    let name = match wire::registered_name(call, "name", name) {
        Ok(name) => name,
        Err(invalid) => return CommandOutcome::NotApplied(reason_of_invalid::<N>(invalid)),
    };
    let reason = match wire::operator_reason(call, reason) {
        Ok(reason) => reason,
        Err(invalid) => return CommandOutcome::NotApplied(reason_of_invalid::<N>(invalid)),
    };
    match shared
        .link
        .run::<O>(NamedCommandArgs { name, reason })
        .await
    {
        Ok(applied) => command_applied_of(applied).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Schedules::remove`.
pub(crate) async fn schedule_remove(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<ScheduleRemoveReason> {
    named_command::<RemoveSchedule, _>(shared, CallName::RemoveSchedule, name, reason).await
}

/// `Schedules::pause`.
pub(crate) async fn schedule_pause(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<SchedulePauseReason> {
    named_command::<PauseSchedule, _>(shared, CallName::PauseSchedule, name, reason).await
}

/// `Schedules::resume`.
pub(crate) async fn schedule_resume(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<SchedulePauseReason> {
    named_command::<ResumeSchedule, _>(shared, CallName::ResumeSchedule, name, reason).await
}

/// `Schedules::fire`.
pub(crate) async fn schedule_fire(
    shared: &ClientShared,
    name: &str,
    fire_time: DateTime<Utc>,
    reason: &str,
) -> FireOutcome {
    let call = CallName::FireSchedule;
    let fire_time = match wire::wire_instant(call, "fire_time", fire_time) {
        Ok(fire_time) => fire_time,
        Err(invalid) => return FireOutcome::NotFired(reason_of_invalid(invalid)),
    };
    let request = match Args::new()
        .plain("name", json!(name))
        .typed("fire_time", &fire_time)
        .plain("reason", json!(reason))
        .read::<FireArgs>(call)
    {
        Ok(request) => request,
        Err(invalid) => return FireOutcome::NotFired(reason_of_invalid(invalid)),
    };
    match shared.link.run::<FireSchedule>(request).await {
        Ok(fired) => {
            let run = fired_run_ref(&fired);
            match fired.already_fired {
                true => FireOutcome::AlreadyFired {
                    fire_time: fired.fire_time,
                    run,
                },
                false => FireOutcome::Fired {
                    fire_time: fired.fire_time,
                    run,
                    skipped_before: fired.skipped_before,
                },
            }
        }
        Err(refusal) => fire_failure(refusal),
    }
}

/// The typed ref of the target of a manual fire, from the run id and target facts of the core. Pure.
fn fired_run_ref(fired: &ScheduleFired) -> AnyRunRef {
    let id = crate::refusal_map::run_id_of(fired.run);
    match (&fired.target, id) {
        (FiredRunTarget::Task { task_name }, RunId::Task(id)) => {
            AnyRunRef::Task(TaskRunRef::of_parts(id, task_name.clone()))
        }
        (
            FiredRunTarget::DurableFunction {
                workflow_name,
                workflow_version,
            },
            RunId::Workflow(id),
        ) => AnyRunRef::DurableFunction(DurableRunRef::of_parts(
            id,
            workflow_name.clone(),
            workflow_version_of(*workflow_version),
        )),
        (
            FiredRunTarget::Graph {
                workflow_name,
                workflow_version,
            },
            RunId::Workflow(id),
        ) => AnyRunRef::Graph(GraphRunRef::of_parts(
            id,
            workflow_name.clone(),
            workflow_version_of(*workflow_version),
        )),
        (
            FiredRunTarget::Task { .. }
            | FiredRunTarget::DurableFunction { .. }
            | FiredRunTarget::Graph { .. },
            RunId::Task(_) | RunId::Workflow(_),
        ) => crate::link::defect(
            "schedules.fire".to_owned(),
            "the core answered a run id and a target of different kinds".to_owned(),
        ),
    }
}

/// `version` as the version of a workflow ref. Pure.
fn workflow_version_of(version: i16) -> u16 {
    match u16::try_from(version) {
        Ok(version) => version,
        Err(_) => crate::link::defect(
            "schedules.fire".to_owned(),
            format!("the workflow version {version} is outside 1 to 32,767"),
        ),
    }
}

/// THE PLACE of `MaybeFired`: the core refusal of a manual fire as the outcome of `fire`.
fn fire_failure(refusal: horsies_core::refusal::Refusal) -> FireOutcome {
    fire_failure_of(any_refusal(refusal))
}

fn fire_failure_of(any: AnyRefusal) -> FireOutcome {
    match any.form() {
        RefusalForm::LostReplyReadsTheState(reply) => {
            FireOutcome::MaybeFired(MaybeFired { reason: reply })
        }
        RefusalForm::LostReplyRepeatable { reply, .. } => {
            crate::commands::another_repair("schedules.fire", reply.retry())
        }
        RefusalForm::LostReplySameCall(reply) => {
            crate::commands::another_repair("schedules.fire", reply.retry())
        }
        other @ (RefusalForm::KeyConflict { .. }
        | RefusalForm::ScheduleNameTaken
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => FireOutcome::NotFired(from_any(other.into())),
    }
}

/// `Schedules::state`.
pub(crate) async fn schedule_state(
    shared: &ClientShared,
    name: &str,
) -> Result<ScheduleState, ScheduleReadReason> {
    use horsies_core::operations::commands::{ScheduleFiringState, ScheduleOwner as CoreOwner};
    let name = wire::registered_name(CallName::ScheduleState, "name", name)
        .map_err(reason_of_invalid::<ScheduleReadReason>)?;
    match shared
        .link
        .run::<ReadScheduleState>(NameArgs { name })
        .await
    {
        Ok(read) => Ok(ScheduleState {
            state: match read.firing {
                ScheduleFiringState::Firing => ScheduleStateCode::Firing,
                ScheduleFiringState::Paused => ScheduleStateCode::Paused,
            },
            owner: match read.owner {
                CoreOwner::Code => ScheduleOwner::Code,
                CoreOwner::Data => ScheduleOwner::Data,
            },
            target: read.target,
            next_fire_at: read.next_fire_at,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Schedules::fires`.
pub(crate) async fn schedule_fires(
    shared: &ClientShared,
    name: &str,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    page: PageRequest,
) -> Result<Page<Fire>, ScheduleFiresReadReason> {
    let call = CallName::ScheduleFires;
    let mut args = Args::new()
        .plain("name", json!(name))
        .plain("page_size", json!(page.size()));
    if let Some(after) = page.after_cursor() {
        args = args.plain("after", json!(after.as_text()));
    }
    for (field, time) in [("from_at", from), ("to_at", to)] {
        if let Some(time) = time {
            let time = wire::wire_instant(call, field, time)
                .map_err(reason_of_invalid::<ScheduleFiresReadReason>)?;
            args = args.typed(field, &time);
        }
    }
    let request = args
        .read::<FiresArgs>(call)
        .map_err(reason_of_invalid::<ScheduleFiresReadReason>)?;
    match shared.link.run::<ListScheduleFires>(request).await {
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
                        } => Fire::Fired {
                            fire_time,
                            run: RunId::Task(task_run_of(task_run_id)),
                            skipped_before: crate::link::narrowed::<_, u32>(
                                "schedule fires",
                                skipped_before,
                            ),
                        },
                        ScheduleFireEntryKind::FiredWorkflowRun {
                            workflow_run_id,
                            skipped_before,
                            ..
                        } => Fire::Fired {
                            fire_time,
                            run: RunId::Workflow(workflow_run_of(workflow_run_id)),
                            skipped_before: crate::link::narrowed::<_, u32>(
                                "schedule fires",
                                skipped_before,
                            ),
                        },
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
                                ScheduleRefusalCause::FireTimeTakenByAnotherRun => {
                                    FireRefusalCode::FireTimeTakenByAnotherRun
                                }
                                ScheduleRefusalCause::LimitKeyInvalid => {
                                    FireRefusalCode::LimitKeyInvalid
                                }
                                ScheduleRefusalCause::StoredInputUnreadable => {
                                    FireRefusalCode::StoredInputUnreadable
                                }
                                ScheduleRefusalCause::TargetIsNotAQueuedTask => {
                                    FireRefusalCode::TargetIsNotAQueuedTask
                                }
                            },
                            skipped_before: crate::link::narrowed::<_, u32>(
                                "schedule fires",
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

// ---------------------------------------------------------------------------------------------------------------------
// Run lists
// ---------------------------------------------------------------------------------------------------------------------

/// A filter whose builders do not fit its list is a defect of the caller's program: it panics with the builder named.
fn misused(builder: &str, list: &ListKind) -> ! {
    crate::link::defect(
        "list_runs".to_owned(),
        format!("the builder {builder} does not apply to the list {list:?}"),
    )
}

fn not_completed_end(end: RunEndKind, list: &ListKind) -> NotCompletedEnd {
    match end {
        RunEndKind::Failed => NotCompletedEnd::Failed,
        RunEndKind::Cancelled => NotCompletedEnd::Cancelled,
        RunEndKind::DeadlinePassed => NotCompletedEnd::DeadlinePassed,
        RunEndKind::Completed => misused("end(Completed)", list),
    }
}

fn open_state(state: TaskRunStateCode, list: &ListKind) -> OpenTaskState {
    match state {
        TaskRunStateCode::Waiting => OpenTaskState::Waiting,
        TaskRunStateCode::WaitsForWorkflowRun => OpenTaskState::WaitsForWorkflowRun,
        TaskRunStateCode::Claimed => OpenTaskState::Claimed,
        TaskRunStateCode::Running => OpenTaskState::Running,
        TaskRunStateCode::Cancelling => OpenTaskState::Cancelling,
        TaskRunStateCode::Ended => misused("task_state(Ended)", list),
    }
}

fn task_target(filter: &RunFilter) -> TaskTarget {
    match (&filter.name, &filter.definition) {
        (None, None) => TaskTarget::EveryTask,
        (Some(name), None) => TaskTarget::Task { name: name.clone() },
        (None, Some((name, None))) => TaskTarget::Task {
            name: (*name).to_owned(),
        },
        (None, Some((_, Some(_)))) => misused("definition (a workflow)", &filter.list),
        (Some(_), Some(_)) => misused("name together with definition", &filter.list),
    }
}

fn workflow_target(filter: &RunFilter) -> WorkflowTarget {
    match (&filter.name, &filter.definition) {
        (None, None) => WorkflowTarget::EveryWorkflow,
        (Some(name), None) => WorkflowTarget::AllVersions { name: name.clone() },
        (None, Some((name, Some(version)))) => match i16::try_from(*version) {
            Ok(version) => WorkflowTarget::OneVersion {
                name: (*name).to_owned(),
                version,
            },
            Err(_) => misused("definition (a version above 15 bits)", &filter.list),
        },
        (None, Some((_, None))) => misused("definition (a task)", &filter.list),
        (Some(_), Some(_)) => misused("name together with definition", &filter.list),
    }
}

fn forbid(filter: &RunFilter, task_state: bool, workflow_state: bool, end: bool, reasons: bool) {
    let list = &filter.list;
    if filter.task_state.is_some() && !task_state {
        misused("task_state", list);
    }
    if filter.workflow_state.is_some() && !workflow_state {
        misused("workflow_state", list);
    }
    if filter.end.is_some() && !end {
        misused("end", list);
    }
    if !filter.reasons.is_empty() && !reasons {
        misused("reasons", list);
    }
}

/// The filter of the core for `filter`.
/// Checks the name and the time bound of a filter.
///
/// Errors: `InvalidCall` for a name that is empty, above its bound or has a NUL character, and for a time that the wire
/// does not hold ([`wire::wire_instant`]). Pure.
fn check_filter(filter: &RunFilter) -> Result<(), InvalidCall> {
    let call = CallName::ListRuns;
    let name = match (&filter.name, &filter.definition) {
        (Some(name), _) => Some(name.as_str()),
        (None, Some((name, _))) => Some(*name),
        (None, None) => None,
    };
    if let Some(name) = name {
        wire::registered_name(call, "filter", name)?;
    }
    if let Some(before) = filter.before {
        wire::wire_instant(call, "filter", before)?;
    }
    Ok(())
}

fn core_filter_of(filter: &RunFilter) -> CoreRunFilter {
    let before = filter
        .before
        .map_or(RunsBefore::NoBound, RunsBefore::Before);
    let list = &filter.list;
    match list {
        ListKind::TaskRuns => {
            forbid(filter, true, false, true, false);
            let scope = match (filter.task_state, filter.end) {
                (None, None) => TaskRunScope::OpenAndNotCompleted,
                (Some(state), None) => TaskRunScope::OpenInState(open_state(state, list)),
                (None, Some(end)) => TaskRunScope::NotCompleted(Some(not_completed_end(end, list))),
                (Some(_), Some(_)) => misused("task_state together with end", list),
            };
            CoreRunFilter::TaskRuns {
                target: task_target(filter),
                scope,
                before,
            }
        }
        ListKind::NotCompletedTaskRuns => {
            forbid(filter, false, false, true, false);
            CoreRunFilter::TaskRuns {
                target: task_target(filter),
                scope: TaskRunScope::NotCompleted(
                    filter.end.map(|end| not_completed_end(end, list)),
                ),
                before,
            }
        }
        ListKind::LiveTaskRuns => {
            forbid(filter, false, false, false, false);
            CoreRunFilter::LiveTaskRuns {
                target: task_target(filter),
                before,
            }
        }
        ListKind::WorkflowRuns => {
            forbid(filter, false, true, true, false);
            let scope = match (filter.workflow_state, filter.end) {
                (None, None) => WorkflowRunScope::EveryRun,
                (Some(state), None) => {
                    WorkflowRunScope::InState(crate::mirror::workflow_run_state_code_to_core(state))
                }
                (None, Some(end)) => {
                    WorkflowRunScope::EndedAs(crate::mirror::run_end_kind_to_core(end))
                }
                (Some(_), Some(_)) => misused("workflow_state together with end", list),
            };
            CoreRunFilter::WorkflowRuns {
                target: workflow_target(filter),
                scope,
                before,
            }
        }
        ListKind::NotCompletedWorkflowRuns => {
            forbid(filter, false, false, true, false);
            CoreRunFilter::NotCompletedWorkflowRuns {
                target: workflow_target(filter),
                end: filter.end.map(|end| not_completed_end(end, list)),
                before,
            }
        }
        ListKind::Quarantined => {
            forbid(filter, false, false, false, true);
            CoreRunFilter::Quarantined {
                target: workflow_target(filter),
                reasons: filter
                    .reasons
                    .iter()
                    .copied()
                    .map(crate::mirror::quarantine_reason_to_core)
                    .collect(),
                before,
            }
        }
        ListKind::ChildrenOf(run) => CoreRunFilter::ChildrenOf {
            parent: run.to_core().uuid(),
        },
        ListKind::StepsOf(run) => CoreRunFilter::StepsOf {
            run: run.to_core().uuid(),
        },
        ListKind::RerunsOf(run) => CoreRunFilter::RerunsOf {
            source: match run {
                RunId::Task(id) => RunSubject::TaskRun(id.to_core().uuid()),
                RunId::Workflow(id) => RunSubject::WorkflowRun(id.to_core().uuid()),
            },
        },
    }
}

fn task_open_code(code: TaskRunStateCode) -> TaskRunOpenCode {
    match code {
        TaskRunStateCode::Waiting => TaskRunOpenCode::Waiting,
        TaskRunStateCode::WaitsForWorkflowRun => TaskRunOpenCode::WaitsForWorkflowRun,
        TaskRunStateCode::Claimed => TaskRunOpenCode::Claimed,
        TaskRunStateCode::Running => TaskRunOpenCode::Running,
        TaskRunStateCode::Cancelling => TaskRunOpenCode::Cancelling,
        TaskRunStateCode::Ended => crate::link::defect(
            "list_runs".to_owned(),
            "an open task run has the state Ended".to_owned(),
        ),
    }
}

/// The form of a listed workflow run, as the core gives it: the list also shows a run whose workflow this client does
/// not define.
fn workflow_form_of(form: CoreRunForm) -> WorkflowForm {
    match form {
        CoreRunForm::DurableFunction => WorkflowForm::DurableFunction,
        CoreRunForm::Graph => WorkflowForm::Graph,
        CoreRunForm::Task => crate::link::defect(
            "list_runs".to_owned(),
            "the form of a listed workflow run is a task".to_owned(),
        ),
    }
}

/// The summary of one listed run.
pub(crate) fn run_summary_of(summary: &PublicRunSummary) -> RunSummary {
    match (summary.subject, summary.state) {
        (RunSubject::TaskRun(id), RunState::Task(code)) => {
            let code = crate::mirror::task_run_state_code_of_core(code);
            let state = match (code, summary.end) {
                (TaskRunStateCode::Ended, Some(end)) => TaskRunStatus::Ended(RunEnded {
                    end: crate::mirror::run_end_kind_of_core(end),
                }),
                (TaskRunStateCode::Ended, None) => crate::link::defect(
                    "list_runs".to_owned(),
                    "an ended task run has no end kind".to_owned(),
                ),
                (open, _) => TaskRunStatus::Open(TaskRunOpen {
                    code: task_open_code(open),
                }),
            };
            RunSummary::Task(TaskRunSummary {
                run: task_run_of(id),
                name: summary.name.clone(),
                state,
                sent_at: summary.sent_at,
            })
        }
        (RunSubject::WorkflowRun(id), RunState::Workflow(code)) => {
            let run = workflow_run_of(id);
            let version = match summary.workflow_version {
                Some(version) => version_of(version),
                None => crate::link::defect(
                    "list_runs".to_owned(),
                    "a workflow run summary has no version".to_owned(),
                ),
            };
            let code = crate::mirror::workflow_run_state_code_of_core(code);
            let form = workflow_form_of(summary.form);
            let pause_reason = || match summary.pause_reason {
                Some(reason) => crate::mirror::pause_reason_of_core(reason),
                None => crate::link::defect(
                    "list_runs".to_owned(),
                    format!("the paused run {run} has no pause reason"),
                ),
            };
            let quarantine = || match &summary.quarantine {
                Some(quarantine) => quarantine_of(&run, quarantine),
                None => crate::link::defect(
                    "list_runs".to_owned(),
                    format!("the quarantined run {run} has no quarantine"),
                ),
            };
            let state = match code {
                WorkflowRunStateCode::Active => WorkflowRunStatus::Open(WorkflowRunOpen {
                    code: WorkflowRunOpenCode::Active,
                }),
                WorkflowRunStateCode::Ending => WorkflowRunStatus::Open(WorkflowRunOpen {
                    code: WorkflowRunOpenCode::Ending,
                }),
                WorkflowRunStateCode::Paused => WorkflowRunStatus::Paused(WorkflowRunPaused {
                    pause_reason: pause_reason(),
                }),
                WorkflowRunStateCode::Quarantined => {
                    WorkflowRunStatus::Quarantined(WorkflowRunQuarantined {
                        code: WorkflowRunQuarantinedCode::Quarantined,
                        quarantine: quarantine(),
                    })
                }
                WorkflowRunStateCode::QuarantinedWhileEnding => {
                    WorkflowRunStatus::Quarantined(WorkflowRunQuarantined {
                        code: WorkflowRunQuarantinedCode::QuarantinedWhileEnding,
                        quarantine: quarantine(),
                    })
                }
                WorkflowRunStateCode::QuarantinedWhilePaused => {
                    WorkflowRunStatus::QuarantinedWhilePaused(WorkflowRunQuarantinedWhilePaused {
                        quarantine: quarantine(),
                        pause_reason: pause_reason(),
                    })
                }
                WorkflowRunStateCode::Ended => match summary.end {
                    Some(end) => WorkflowRunStatus::Ended(RunEnded {
                        end: crate::mirror::run_end_kind_of_core(end),
                    }),
                    None => crate::link::defect(
                        "list_runs".to_owned(),
                        "an ended workflow run has no end kind".to_owned(),
                    ),
                },
            };
            RunSummary::Workflow(WorkflowRunSummary {
                run,
                form,
                name: summary.name.clone(),
                workflow_version: version,
                state,
                sent_at: summary.sent_at,
            })
        }
        (subject, state) => crate::link::defect(
            "list_runs".to_owned(),
            format!(
                "a run summary of {subject:?} has the state {state:?}, which is of another kind of run"
            ),
        ),
    }
}

/// `Ops::list_runs`.
pub(crate) async fn list_runs(
    shared: &ClientShared,
    filter: RunFilter,
    page: PageRequest,
) -> Result<RunPage, ListRunsReason> {
    let after = match page.after_cursor() {
        None => None,
        Some(cursor) => match RunListCursor::parse(cursor.as_text()) {
            Ok(cursor) => Some(cursor),
            Err(error) => {
                return Err(reason_of_invalid(wire::invalid_call(
                    CallName::ListRuns,
                    crate::link::invalid_call_code_of_core(error.invalid_call_code()),
                    "after",
                    error.to_string(),
                )));
            }
        },
    };
    let page_size = match wire::int_of(CallName::ListRuns, "page.size", i64::from(page.size())) {
        Ok(size) => size,
        Err(refused) => return Err(reason_of_invalid(refused)),
    };
    check_filter(&filter).map_err(reason_of_invalid::<ListRunsReason>)?;
    let request = ListRunsRequest {
        filter: core_filter_of(&filter),
        page_size,
        after,
    };
    match shared.link.run::<ListRuns>(request).await {
        Ok(answer) => Ok(RunPage {
            items: answer.items.iter().map(run_summary_of).collect(),
            next_page: answer
                .next_after
                .map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text()))),
            position: FeedPosition::of_core(answer.position),
            scan_limit_reached: matches!(answer.scan, RunPageScan::ScanLimitReached),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Operator calls
// ---------------------------------------------------------------------------------------------------------------------

/// `Ops::drain_worker`.
pub(crate) async fn drain_worker(
    shared: &ClientShared,
    worker: &WorkerId,
    reason: &str,
) -> CommandOutcome<DrainReason> {
    let reason = match wire::operator_reason(CallName::DrainWorker, reason) {
        Ok(reason) => reason,
        Err(refused) => {
            return CommandOutcome::NotApplied(reason_of_invalid::<DrainReason>(refused));
        }
    };
    match shared
        .link
        .run::<DrainWorker>(DrainWorkerRequest {
            worker: worker.to_core(),
            reason: ReasonWire(reason),
        })
        .await
    {
        Ok(applied) => command_applied_of(applied).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Ops::registered_workflow`.
pub(crate) async fn registered_workflow(
    shared: &ClientShared,
    name: &str,
    version: Option<u16>,
) -> Result<RegisteredWorkflow, RegisteredWorkflowReason> {
    let call = CallName::RegisteredWorkflow;
    let name = wire::registered_name(call, "name", name)
        .map_err(reason_of_invalid::<RegisteredWorkflowReason>)?;
    let version = match version {
        None => None,
        Some(number) => match VersionNumber::new(number) {
            Ok(number) => Some(VersionWire(number)),
            Err(refused) => {
                let (code, field) = refused.invalid_call();
                return Err(reason_of_invalid(wire::invalid_call(
                    call,
                    crate::link::invalid_call_code_of_core(code),
                    &field.text(horsies_core::client::ClientFamily::Rust),
                    refused.to_string(),
                )));
            }
        },
    };
    match shared
        .link
        .run::<ReadRegisteredWorkflow>(RegisteredWorkflowRequest { name, version })
        .await
    {
        Ok(found) => Ok(RegisteredWorkflow {
            name: found.name,
            versions: found
                .versions
                .into_iter()
                .map(|version| RegisteredVersion {
                    version: version_of(version.version),
                    queue: version.queue,
                    execution: execution_kind_of_mode(version.execution),
                    registered_at: version.registered_at,
                })
                .collect(),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn execution_kind_of_mode(
    mode: horsies_core::definitions::ExecutionMode,
) -> crate::definitions::ExecutionKind {
    use horsies_core::definitions::ExecutionMode;
    match mode {
        ExecutionMode::Isolated => crate::definitions::ExecutionKind::Isolated,
        ExecutionMode::SharedAsync => crate::definitions::ExecutionKind::SharedAsync,
        ExecutionMode::SharedThread => crate::definitions::ExecutionKind::SharedThread,
    }
}

/// `Ops::database_time`.
pub(crate) async fn database_time(shared: &ClientShared) -> Result<Timestamp, OpsReadReason> {
    match shared.link.run::<ReadDatabaseTime>(ReadDatabaseTime).await {
        Ok(time) => Ok(time),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The feed
// ---------------------------------------------------------------------------------------------------------------------

fn feed_reader_name(
    call: CallName,
    name: &str,
) -> Result<horsies_core::operations::feed::FeedReaderName, InvalidCall> {
    horsies_core::operations::feed::FeedReaderName::parse(name).map_err(|error| {
        wire::invalid_call(
            call,
            crate::link::invalid_call_code_of_core(error.invalid_call()),
            "name",
            error.to_string(),
        )
    })
}

fn feed_max_lag(
    call: CallName,
    max_lag: Duration,
) -> Result<horsies_core::operations::feed::FeedMaxLag, InvalidCall> {
    horsies_core::operations::feed::FeedMaxLag::new(max_lag).map_err(|error| {
        wire::invalid_call(
            call,
            InvalidCallCode::DurationOutOfRange,
            "max_lag",
            error.to_string(),
        )
    })
}

/// `Feed::register`.
pub(crate) async fn feed_register(
    shared: &ClientShared,
    name: &str,
    start: FeedStart,
    max_lag: Duration,
) -> RegisterOutcome {
    use horsies_core::operations::feed::{FeedStartAt, RegisterFeedReader};
    let call = CallName::RegisterFeedReader;
    let not_registered =
        |invalid: InvalidCall| RegisterOutcome::ReaderNotRegistered(reason_of_invalid(invalid));
    let name = match feed_reader_name(call, name) {
        Ok(name) => name,
        Err(invalid) => return not_registered(invalid),
    };
    let max_lag = match feed_max_lag(call, max_lag) {
        Ok(max_lag) => max_lag,
        Err(invalid) => return not_registered(invalid),
    };
    let start = match start {
        FeedStart::Now => FeedStartAt::Now,
        FeedStart::Oldest => FeedStartAt::Oldest,
        FeedStart::After(position) => FeedStartAt::After(position.to_core()),
    };
    match shared
        .link
        .run::<RegisterFeedReader>(RegisterFeedReader {
            name,
            start,
            max_lag,
        })
        .await
    {
        Ok(registered) => {
            let position = FeedPosition::of_core(registered.position);
            match registered.already_registered {
                true => RegisterOutcome::ReaderAlreadyRegistered { position },
                false => RegisterOutcome::ReaderRegistered { position },
            }
        }
        Err(refusal) => register_failure(refusal),
    }
}

/// The defect of a lost feed write whose repair is not the same call.
fn not_the_same_call(subject: &str, retry: RetryCondition) -> ! {
    crate::link::defect(
        subject.to_owned(),
        format!("expected a lost reply with retry SAME_CALL_AGAIN, got {retry:?}"),
    )
}

/// THE PLACE of `MaybeReaderRegistered`: the core refusal of a feed register as the outcome of `register`.
fn register_failure(refusal: horsies_core::refusal::Refusal) -> RegisterOutcome {
    register_failure_of(any_refusal(refusal))
}

fn register_failure_of(any: AnyRefusal) -> RegisterOutcome {
    match any.form() {
        RefusalForm::LostReplySameCall(reply) => {
            RegisterOutcome::MaybeReaderRegistered(MaybeReaderRegistered { reason: reply })
        }
        RefusalForm::LostReplyRepeatable { reply, .. } => {
            not_the_same_call("feed.register", reply.retry())
        }
        RefusalForm::LostReplyReadsTheState(reply) => {
            not_the_same_call("feed.register", reply.retry())
        }
        other @ (RefusalForm::KeyConflict { .. }
        | RefusalForm::ScheduleNameTaken
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => RegisterOutcome::ReaderNotRegistered(from_any(other.into())),
    }
}

/// `Feed::unregister`.
pub(crate) async fn feed_unregister(shared: &ClientShared, name: &str) -> UnregisterOutcome {
    use horsies_core::operations::feed::UnregisterFeedReader;
    let name = match feed_reader_name(CallName::UnregisterFeedReader, name) {
        Ok(name) => name,
        Err(invalid) => return UnregisterOutcome::ReaderNotRemoved(reason_of_invalid(invalid)),
    };
    match shared
        .link
        .run::<UnregisterFeedReader>(UnregisterFeedReader { name })
        .await
    {
        Ok(removed) => match removed.already_absent {
            true => UnregisterOutcome::ReaderAlreadyAbsent,
            false => UnregisterOutcome::ReaderRemoved,
        },
        Err(refusal) => unregister_failure(refusal),
    }
}

/// THE PLACE of `MaybeReaderRemoved`: the core refusal of a feed unregister as the outcome of `unregister`.
fn unregister_failure(refusal: horsies_core::refusal::Refusal) -> UnregisterOutcome {
    unregister_failure_of(any_refusal(refusal))
}

fn unregister_failure_of(any: AnyRefusal) -> UnregisterOutcome {
    match any.form() {
        RefusalForm::LostReplySameCall(reply) => {
            UnregisterOutcome::MaybeReaderRemoved(MaybeReaderRemoved { reason: reply })
        }
        RefusalForm::LostReplyRepeatable { reply, .. } => {
            not_the_same_call("feed.unregister", reply.retry())
        }
        RefusalForm::LostReplyReadsTheState(reply) => {
            not_the_same_call("feed.unregister", reply.retry())
        }
        other @ (RefusalForm::KeyConflict { .. }
        | RefusalForm::ScheduleNameTaken
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => UnregisterOutcome::ReaderNotRemoved(from_any(other.into())),
    }
}

/// `Feed::read`.
pub(crate) async fn feed_read(
    shared: &ClientShared,
    name: &str,
    after: &FeedPosition,
    max_wait: Duration,
) -> FeedReadOutcome {
    use horsies_core::operations::feed::{FeedReadAnswer as CoreAnswer, ReadFeed};
    let call = CallName::ReadFeed;
    let not_read = |invalid: InvalidCall| FeedReadOutcome::NotRead(reason_of_invalid(invalid));
    let name = match feed_reader_name(call, name) {
        Ok(name) => name,
        Err(invalid) => return not_read(invalid),
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(max_wait) => max_wait,
        Err(invalid) => return not_read(invalid),
    };
    match shared
        .link
        .run::<ReadFeed>(ReadFeed {
            name,
            after: after.to_core(),
            max_wait,
        })
        .await
    {
        Ok(CoreAnswer::Empty { position }) => FeedReadOutcome::FeedEmpty {
            position: FeedPosition::of_core(position),
        },
        Ok(CoreAnswer::Window(window)) => FeedReadOutcome::FeedWindow {
            events: window
                .events
                .into_iter()
                .map(|item| EventAtPosition {
                    event: crate::events_map::feed_event_of_notice(&item.notice),
                    position: FeedPosition::of_core(item.position),
                    at: item.at,
                })
                .collect(),
            last_position: FeedPosition::of_core(window.last_position),
        },
        Err(refusal) => feed_read_failure(refusal),
    }
}

/// THE PLACE of `MaybeAcknowledged`: the core refusal of a feed read as the outcome of `read`.
fn feed_read_failure(refusal: horsies_core::refusal::Refusal) -> FeedReadOutcome {
    feed_read_failure_of(any_refusal(refusal))
}

fn feed_read_failure_of(any: AnyRefusal) -> FeedReadOutcome {
    match any.form() {
        RefusalForm::LostReplySameCall(reply) => {
            FeedReadOutcome::MaybeAcknowledged(MaybeAcknowledged { reason: reply })
        }
        RefusalForm::LostReplyRepeatable { reply, .. } => {
            not_the_same_call("feed.read", reply.retry())
        }
        RefusalForm::LostReplyReadsTheState(reply) => not_the_same_call("feed.read", reply.retry()),
        other @ (RefusalForm::KeyConflict { .. }
        | RefusalForm::ScheduleNameTaken
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => FeedReadOutcome::NotRead(from_any(other.into())),
    }
}

/// `Feed::current_position`.
pub(crate) async fn feed_current_position(
    shared: &ClientShared,
) -> Result<FeedPosition, OpsReadReason> {
    use horsies_core::operations::feed::ReadFeedPosition;
    match shared.link.run::<ReadFeedPosition>(ReadFeedPosition).await {
        Ok(position) => Ok(FeedPosition::of_core(position)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Health, the live check, the replay test, notices, the web UI
// ---------------------------------------------------------------------------------------------------------------------

fn worker_state_of(state: horsies_core::operations::ops::WorkerStateOfRow) -> WorkerStateCode {
    use horsies_core::operations::ops::WorkerStateOfRow;
    match state {
        WorkerStateOfRow::Live => WorkerStateCode::Live,
        WorkerStateOfRow::DrainRequested { .. } => WorkerStateCode::DrainRequested,
        WorkerStateOfRow::Stopped { .. } => WorkerStateCode::Stopped,
        WorkerStateOfRow::DeclaredDead { .. } => WorkerStateCode::DeclaredDead,
    }
}

fn telemetry_state_of(state: horsies_core::operations::ops::TelemetryState) -> TelemetryState {
    use horsies_core::operations::ops::TelemetryState as Core;
    match state {
        Core::Off => TelemetryState::Off,
        Core::Binding => TelemetryState::Binding,
        Core::Serving => TelemetryState::Serving,
        Core::Down => TelemetryState::Down,
    }
}

fn child_state_of(state: horsies_core::operations::ops::ChildState) -> ChildProcessState {
    use horsies_core::operations::ops::ChildState;
    match state {
        ChildState::Serving => ChildProcessState::Serving,
        ChildState::Closing => ChildProcessState::Closing,
        ChildState::Draining => ChildProcessState::Draining,
        ChildState::Killed => ChildProcessState::KilledExitNotSeen,
    }
}

fn drain_clock_of(drain: horsies_core::operations::ops::ChildDrainClock) -> DrainClock {
    use horsies_core::operations::ops::ChildDrainClock as Core;
    match drain {
        Core::NoDrainClock => DrainClock::NoDrainClock,
        Core::Running {
            started_at,
            deadline,
        } => DrainClock::DrainClockRunning(DrainClockRunning {
            started_at,
            deadline,
        }),
    }
}

fn health_check_name_of(name: horsies_core::operations::ops::HealthCheckName) -> HealthCheckName {
    use horsies_core::operations::ops::HealthCheckName as Core;
    match name {
        Core::Schema => HealthCheckName::Schema,
        Core::FutureIdRanges => HealthCheckName::FutureIdRanges,
        Core::FeedReaderLag => HealthCheckName::FeedReaderLag,
        Core::TaskBodyMissing => HealthCheckName::TaskBodyMissing,
        Core::FeedSequencerLag => HealthCheckName::FeedSequencerLag,
        Core::PinnedRanges => HealthCheckName::PinnedRanges,
        Core::EndingRuns => HealthCheckName::EndingRuns,
        Core::UnservedRoutes => HealthCheckName::UnservedRoutes,
    }
}

fn health_status_of(status: horsies_core::operations::ops::HealthStatus) -> HealthCheckStatus {
    use horsies_core::operations::ops::HealthStatus;
    match status {
        HealthStatus::Passing => HealthCheckStatus::Passing,
        HealthStatus::Failing => HealthCheckStatus::Failing,
    }
}

fn worker_entry_of(entry: horsies_core::operations::ops::WorkerEntry) -> WorkerEntry {
    use horsies_core::operations::ops::WorkerEntry as Core;
    match entry {
        Core::NotYetReported(worker) => WorkerEntry::WithoutSnapshot {
            id: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(worker.worker_id)),
            state: worker_state_of(worker.state),
            started_at: worker.started_at,
            last_beat_at: worker.last_beat_at,
        },
        Core::Reported(worker) => {
            let snap = worker.snapshot;
            let seats_busy = snap.seats_busy();
            let seats_total = crate::link::narrowed::<_, u32>("health", snap.seats.total());
            WorkerEntry::Reported(WorkerFacts {
                id: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(worker.worker_id)),
                profile: snap.profile,
                state: worker_state_of(worker.state),
                hostname: snap.hostname,
                pid: crate::link::narrowed::<_, u32>("health", snap.pid),
                started_at: worker.started_at,
                snapshot_at: snap.snapshot_at,
                last_beat_at: worker.last_beat_at,
                memory_bytes: snap
                    .memory_bytes
                    .and_then(|bytes| u64::try_from(bytes).ok()),
                children_memory_bytes: snap
                    .children_memory_bytes
                    .and_then(|bytes| u64::try_from(bytes).ok()),
                cpu_millicores: snap
                    .cpu_millicores
                    .and_then(|cores| u32::try_from(cores).ok()),
                children_cpu_millicores: snap
                    .children_cpu_millicores
                    .and_then(|cores| u32::try_from(cores).ok()),
                attempts_running: snap.attempts_running,
                attempts_claimed: snap.attempts_claimed,
                wake_ups_running: snap.wake_ups_running,
                seats_busy,
                seats_total,
                seats_isolated: snap.seats.isolated,
                seats_shared_async: snap.seats.shared_async,
                seats_shared_thread: snap.seats.shared_thread,
                seats_down: snap.seats.down,
                telemetry_state: telemetry_state_of(snap.telemetry),
                queues: snap.queues,
                tasks_without_body: snap.tasks_without_body,
                tasks_without_body_count: snap.tasks_without_body_count,
                child_processes: snap
                    .child_processes
                    .into_iter()
                    .map(|child| ChildProcessFacts {
                        pid: crate::link::narrowed::<_, u32>("health", child.pid),
                        mode: execution_kind_of_mode(child.mode),
                        state: child_state_of(child.state),
                        occupants: crate::link::narrowed::<_, u32>("health", child.occupants),
                        stuck: crate::link::narrowed::<_, u32>("health", child.stuck_occupants),
                        drain: drain_clock_of(child.drain),
                    })
                    .collect(),
                child_process_count: snap.child_process_count,
            })
        }
    }
}

/// `Ops::health`.
pub(crate) async fn health(shared: &ClientShared) -> Result<HealthReport, OpsReadReason> {
    use horsies_core::operations::ops::ReadHealth;
    use horsies_core::operations::wire::families::feed_ops::NoArguments;
    match shared.link.run::<ReadHealth>(NoArguments {}).await {
        Ok(report) => Ok(HealthReport {
            workers: report
                .workers
                .workers
                .into_iter()
                .map(worker_entry_of)
                .collect(),
            checks: report
                .checks
                .into_iter()
                .map(|check| HealthCheck {
                    name: health_check_name_of(check.name),
                    status: health_status_of(check.status),
                    detail: check.detail,
                })
                .collect(),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Ops::check_live`.
pub(crate) async fn check_live(shared: &ClientShared) -> Result<LiveCheckAnswer, OpsReadReason> {
    use horsies_core::operations::ops::check_live::{CheckLive, LiveCheck as Core};
    use horsies_core::operations::wire::families::feed_ops::NoArguments;
    match shared.link.run::<CheckLive>(NoArguments {}).await {
        Ok(Core::Passed(_, reach)) => Ok(LiveCheckAnswer::LiveCheckPassed {
            installation: reach.installation.to_string(),
            short_samples: short_samples_of(reach.short_samples),
        }),
        Ok(Core::Problems(found, reach)) => {
            let (problems, findings) = found
                .problems
                .problems()
                .iter()
                .map(crate::checks::config_problem_of)
                .partition(|entry| entry.severity == crate::client::CheckSeverity::Problem);
            Ok(LiveCheckAnswer::LiveCheckReport {
                problems,
                findings,
                installation: reach.installation.to_string(),
                short_samples: short_samples_of(reach.short_samples),
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// The short samples of the core as the ones of this client. Pure.
fn short_samples_of(
    short: Vec<horsies_core::operations::ops::check_live::ShortSample>,
) -> Vec<crate::outcomes::ShortSample> {
    short
        .into_iter()
        .map(|sample| crate::outcomes::ShortSample {
            values_of: sample.values_of,
            judged: sample.judged,
            wanted: sample.wanted,
            rows_read: sample.rows_read,
        })
        .collect()
}

/// `Ops::install_outbox`.
pub(crate) async fn install_outbox(shared: &ClientShared, database: &str) -> OutboxInstallOutcome {
    use horsies_core::client::APP_DATABASE_NAME_MAX_BYTES;
    use horsies_core::operations::ops::install_outbox::{
        InstallOutbox, OutboxInstallAnswer as Core,
    };
    use horsies_core::operations::wire::families::feed_ops::InstallOutboxRequest;
    let database = match wire::text::<{ APP_DATABASE_NAME_MAX_BYTES }>(
        CallName::InstallOutbox,
        "database",
        database,
    ) {
        Ok(text) => text,
        Err(invalid) => {
            let reason: OutboxInstallReason = reason_of_invalid(invalid);
            return OutboxInstallOutcome::OutboxNotInstalled(reason);
        }
    };
    match shared
        .link
        .run::<InstallOutbox>(InstallOutboxRequest { database })
        .await
    {
        Ok(Core::Installed) => OutboxInstallOutcome::OutboxInstalled,
        Ok(Core::AlreadyCurrent) => OutboxInstallOutcome::OutboxAlreadyCurrent,
        Err(refusal) => {
            OutboxInstallOutcome::OutboxNotInstalled(refusal_of::<OutboxInstallReason>(refusal))
        }
    }
}

/// The public reason of a report group that the core could not test. Pure.
fn could_not_test_reason_of(
    reason: horsies_core::operations::ops::replay_test::ReplayCouldNotTestReason,
) -> ReplayCouldNotTestReason {
    use horsies_core::operations::ops::replay_test::ReplayCouldNotTestReason as CoreReason;
    match reason {
        CoreReason::NoBodyInThisBuild => ReplayCouldNotTestReason::NoBodyInThisBuild,
        CoreReason::ReadFailed => ReplayCouldNotTestReason::ReadFailed,
        CoreReason::RunEndedDuringTest => ReplayCouldNotTestReason::RunEndedDuringTest,
        CoreReason::BodyNewSegmentRefused => ReplayCouldNotTestReason::BodyNewSegmentRefused,
        CoreReason::BodyWorkflowFailed => ReplayCouldNotTestReason::BodyWorkflowFailed,
        CoreReason::BodyCallInvalid => ReplayCouldNotTestReason::BodyCallInvalid,
        CoreReason::BodyCallDeferred => ReplayCouldNotTestReason::BodyCallDeferred,
        CoreReason::RecordUnreadable => ReplayCouldNotTestReason::RecordUnreadable,
    }
}

/// `Ops::replay_test`.
pub(crate) async fn replay_test(
    shared: &ClientShared,
    max_runs: u32,
) -> Result<ReplayAnswer, ReplayTestReason> {
    use horsies_core::operations::ops::replay_test::{
        REPLAY_RUNS_MAXIMUM, REPLAY_RUNS_MINIMUM, ReplayReachedStep, ReplayTest,
    };
    use horsies_core::operations::wire::families::feed_ops::ReplayTestRequest;
    let max_runs_wire =
        wire::int::<{ REPLAY_RUNS_MINIMUM as i64 }, { REPLAY_RUNS_MAXIMUM as i64 }>(
            CallName::ReplayTest,
            "max_runs",
            i64::from(max_runs),
        )
        .map_err(reason_of_invalid::<ReplayTestReason>)?;
    match shared
        .link
        .run::<ReplayTest>(ReplayTestRequest {
            max_runs: max_runs_wire,
        })
        .await
    {
        Ok(report) => {
            let clean = report.clean();
            let groups: Vec<ReplayQuarantineGroup> = report
                .groups
                .into_iter()
                .map(|group| ReplayQuarantineGroup {
                    workflow_name: group.workflow_name,
                    workflow_version: crate::link::narrowed::<_, u16>(
                        "replay_test",
                        group.workflow_version,
                    ),
                    first_difference: group.first_difference,
                    runs: group.runs.into_iter().map(workflow_run_of).collect(),
                    total: group.total,
                })
                .collect();
            let could_not_test: Vec<ReplayCouldNotTestGroup> = report
                .could_not_test
                .into_iter()
                .map(|group| ReplayCouldNotTestGroup {
                    workflow_name: group.workflow_name,
                    workflow_version: crate::link::narrowed::<_, u16>(
                        "replay_test",
                        group.workflow_version,
                    ),
                    step: match group.step {
                        ReplayReachedStep::NoStepReached => ReplayStopStep::NoStepReached,
                        ReplayReachedStep::Step(number) => ReplayStopStep::Step(number),
                    },
                    reason: could_not_test_reason_of(group.reason),
                    runs: group.runs.into_iter().map(workflow_run_of).collect(),
                    total: group.total,
                })
                .collect();
            let replay = ReplayReport {
                tested: report.tested,
                not_tested: report.not_tested,
                could_not_test,
            };
            Ok(match (groups.is_empty(), clean) {
                (false, _) => ReplayAnswer::ReplayFoundProblems {
                    groups,
                    report: replay,
                },
                (true, true) => ReplayAnswer::ReplayClean { report: replay },
                (true, false) => ReplayAnswer::ReplayIncomplete { report: replay },
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Ops::on_notice`. The core raises a defect for a handler with no worker, after `serve` started, or past the limit.
pub(crate) fn on_notice(
    shared: &ClientShared,
    handler: impl Fn(&FeedEvent) + Send + Sync + 'static,
) {
    let index = shared
        .host
        .notice_counter
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let name = format!("on_notice_{}", index + 1);
    let handler = std::sync::Arc::new(handler);
    let child_handler = std::sync::Arc::clone(&handler);
    let child_name = name.clone();
    let result = crate::link::with_defects_sync(|| {
        shared.link.core().register_notice_handler(|set| {
            set.add_blocking::<horsies_core::events::FeedNotice>(name, move |notice| {
                let event = crate::events_map::feed_event_of_notice(&notice);
                handler(&event);
                Ok(())
            })
        })
    });
    if let Err(refused) = result {
        crate::link::defect(
            "on_notice".to_owned(),
            format!("failed to register notice handler: {refused}"),
        );
    }
    shared.host.with_notice_handlers(|set| {
        if let Err(refused) =
            set.add_blocking::<horsies_core::events::FeedNotice>(child_name, move |notice| {
                let event = crate::events_map::feed_event_of_notice(&notice);
                child_handler(&event);
                Ok(())
            })
        {
            crate::link::defect(
                "on_notice".to_owned(),
                format!("failed to register the child notice handler: {refused}"),
            );
        }
    });
}

/// The handler of the web UI of `shared` with the options `page`, and with the declared segment step limit of each
/// durable function version.
pub(crate) fn web_ui_handler(
    shared: &ClientShared,
    allow_commands: bool,
    page: horsies_core::web::WebUiConfig,
) -> horsies_core::web::WebHandler {
    horsies_core::web::WebHandler::from_client_with_options(
        shared.link.core_arc(),
        allow_commands,
        page,
        shared.registry.segment_limits(),
    )
}

/// The value of the header `name`, in any case.
fn header_of(headers: &[(String, String)], name: &str) -> Option<String> {
    let found = headers
        .iter()
        .find(|(header, _)| header.eq_ignore_ascii_case(name));
    found.map(|(_, value)| value.clone())
}

/// The verdicts for a route that needs `need`. The server in front of the web UI decides who reaches it, so a view is
/// allowed; a command is allowed when the web UI allows commands.
fn web_ui_grant(
    need: horsies_core::web::AccessNeed,
    allow_commands: bool,
) -> horsies_core::web::AccessGrant {
    use horsies_core::web::{AccessGrant, AccessNeed, Verdict};
    let (view, act) = match need {
        AccessNeed::Public => (Verdict::NotAsked, Verdict::NotAsked),
        AccessNeed::View => (Verdict::Allowed, Verdict::NotAsked),
        AccessNeed::ViewReportAct | AccessNeed::ViewAndAct if allow_commands => {
            (Verdict::Allowed, Verdict::Allowed)
        }
        AccessNeed::ViewReportAct | AccessNeed::ViewAndAct => (Verdict::Allowed, Verdict::Refused),
    };
    AccessGrant { view, act }
}

/// `WebUi::handle`.
pub(crate) async fn web_ui_handle(
    handler: &horsies_core::web::WebHandler,
    allow_commands: bool,
    request: crate::client::WebUiRequest,
) -> crate::client::WebUiResponse {
    use horsies_core::web::{Method, RequestParts, path_below_mount};
    let Ok(method) = Method::from_bytes(request.method.as_bytes()) else {
        return crate::client::WebUiResponse {
            status: 400,
            headers: vec![(
                "content-type".to_owned(),
                "text/plain; charset=utf-8".to_owned(),
            )],
            body: format!("invalid HTTP method: {:?}", request.method).into_bytes(),
        };
    };
    let (full_path, raw_query) = match request.path.split_once('?') {
        Some((path, query)) => (path, Some(query.to_owned())),
        None => (request.path.as_str(), None),
    };
    let path = path_below_mount(full_path, &request.base_path);
    let grant = web_ui_grant(handler.route_access(&method, path).need, allow_commands);
    let parts = RequestParts {
        method,
        path: path.to_owned(),
        raw_query,
        intent_header: header_of(&request.headers, "x-horsies-intent"),
        content_type: header_of(&request.headers, "content-type"),
        body: request.body.into(),
        base_path: request.base_path,
    };
    let response = crate::link::with_defects(handler.handle(parts, grant)).await;
    let headers = response.headers.iter().map(|(name, value)| {
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        (name.as_str().to_owned(), value)
    });
    crate::client::WebUiResponse {
        status: response.status.as_u16(),
        headers: headers.collect(),
        body: response.body.to_vec(),
    }
}

#[cfg(test)]
mod replay_reason_tests {
    use super::*;
    use horsies_core::operations::ops::replay_test::ReplayCouldNotTestReason as CoreReason;

    /// Each reason of the core has its own public reason; no two share one.
    #[test]
    fn each_core_reason_of_a_replay_group_is_its_own_public_reason() {
        let cases = [
            (
                CoreReason::NoBodyInThisBuild,
                ReplayCouldNotTestReason::NoBodyInThisBuild,
            ),
            (CoreReason::ReadFailed, ReplayCouldNotTestReason::ReadFailed),
            (
                CoreReason::RunEndedDuringTest,
                ReplayCouldNotTestReason::RunEndedDuringTest,
            ),
            (
                CoreReason::BodyNewSegmentRefused,
                ReplayCouldNotTestReason::BodyNewSegmentRefused,
            ),
            (
                CoreReason::BodyWorkflowFailed,
                ReplayCouldNotTestReason::BodyWorkflowFailed,
            ),
            (
                CoreReason::BodyCallInvalid,
                ReplayCouldNotTestReason::BodyCallInvalid,
            ),
            (
                CoreReason::BodyCallDeferred,
                ReplayCouldNotTestReason::BodyCallDeferred,
            ),
            (
                CoreReason::RecordUnreadable,
                ReplayCouldNotTestReason::RecordUnreadable,
            ),
        ];
        let mut seen = std::collections::HashSet::new();
        for (core, public) in cases {
            assert_eq!(could_not_test_reason_of(core), public, "{core:?}");
            assert!(seen.insert(public), "{public:?} answers two core reasons");
        }
    }
}

#[cfg(test)]
mod drain_clock_tests {
    use chrono::{TimeZone, Utc};
    use horsies_core::operations::ops::ChildDrainClock as Core;

    use super::drain_clock_of;
    use crate::runs::DrainClock;

    #[test]
    fn a_child_process_without_a_drain_clock_reads_as_no_drain_clock() {
        assert_eq!(drain_clock_of(Core::NoDrainClock), DrainClock::NoDrainClock);
    }

    #[test]
    fn a_running_drain_clock_reads_with_its_start_and_its_deadline() {
        let started_at = Utc
            .with_ymd_and_hms(2026, 12, 20, 12, 0, 0)
            .single()
            .expect("a valid time");
        let deadline = Utc
            .with_ymd_and_hms(2026, 12, 20, 12, 5, 0)
            .single()
            .expect("a valid time");
        let read = drain_clock_of(Core::Running {
            started_at,
            deadline,
        });
        match read {
            DrainClock::DrainClockRunning(running) => {
                assert_eq!(running.started_at, started_at);
                assert_eq!(running.deadline, deadline);
            }
            DrainClock::NoDrainClock => panic!("a running clock read as no clock"),
        }
    }
}

#[cfg(test)]
mod lost_reply_reason_tests {
    use super::*;
    use crate::refusal_map::any_refusal_parts;
    use horsies_core::operations::{
        CallName as CoreCallName, LostCallKeying, LostCallRecord, LostCallText,
    };
    use horsies_core::refusal::{BoundedRunIds, RefusalKind, RefusalSubject, SubjectTarget};

    fn lost_repeat(call: CoreCallName, keying: LostCallKeying) -> AnyRefusal {
        let subject = RefusalSubject {
            call,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(
            RefusalKind::OutcomeUnknown {
                lost_call: LostCallRecord::new(
                    call,
                    BoundedRunIds::new(Vec::new()).expect("empty runs"),
                    LostCallText::new("text".to_owned()).expect("short text"),
                    keying,
                ),
            },
            &subject,
            "lost",
        )
    }

    fn lost_reads_the_state(call: CoreCallName) -> AnyRefusal {
        let subject = RefusalSubject {
            call,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(RefusalKind::OutcomeUnknownReadsTheState, &subject, "lost")
    }

    fn lost_call_again(call: CoreCallName) -> AnyRefusal {
        let subject = RefusalSubject {
            call,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(RefusalKind::OutcomeUnknownCallAgain, &subject, "lost")
    }

    fn assert_defect(subject: &str, run: impl FnOnce() + std::panic::UnwindSafe) {
        let defect = std::panic::catch_unwind(run)
            .expect_err("expected a HorsiesDefect")
            .downcast::<crate::HorsiesDefect>()
            .expect("expected HorsiesDefect");
        assert!(
            defect.subject.contains(subject),
            "subject={} cause={}",
            defect.subject,
            defect.cause
        );
    }

    #[test]
    fn schedule_and_feed_lost_replies_match_core_and_reject_mismatches() {
        match create_result_of(lost_reads_the_state(CoreCallName::CreateSchedule)) {
            ScheduleCreateOutcome::MaybeScheduleCreated(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallReadsTheState);
            }
            other => panic!("unexpected create outcome: {other:?}"),
        }
        assert_defect("schedules.create", || {
            let _ = create_result_of(lost_call_again(CoreCallName::CreateSchedule));
        });
        assert_defect("schedules.create", || {
            let _ = create_result_of(lost_repeat(
                CoreCallName::CreateSchedule,
                LostCallKeying::Keyed,
            ));
        });

        match fire_failure_of(lost_reads_the_state(CoreCallName::FireSchedule)) {
            FireOutcome::MaybeFired(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallReadsTheState);
            }
            other => panic!("unexpected fire outcome: {other:?}"),
        }
        assert_defect("schedules.fire", || {
            let _ = fire_failure_of(lost_call_again(CoreCallName::FireSchedule));
        });
        assert_defect("schedules.fire", || {
            let _ = fire_failure_of(lost_repeat(
                CoreCallName::FireSchedule,
                LostCallKeying::Keyed,
            ));
        });

        match register_failure_of(lost_call_again(CoreCallName::RegisterFeedReader)) {
            RegisterOutcome::MaybeReaderRegistered(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallAgain);
            }
            other => panic!("unexpected register outcome: {other:?}"),
        }
        assert_defect("feed.register", || {
            let _ = register_failure_of(lost_repeat(
                CoreCallName::RegisterFeedReader,
                LostCallKeying::Unkeyed,
            ));
        });

        match unregister_failure_of(lost_call_again(CoreCallName::UnregisterFeedReader)) {
            UnregisterOutcome::MaybeReaderRemoved(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallAgain);
            }
            other => panic!("unexpected unregister outcome: {other:?}"),
        }
        assert_defect("feed.unregister", || {
            let _ = unregister_failure_of(lost_repeat(
                CoreCallName::UnregisterFeedReader,
                LostCallKeying::Unkeyed,
            ));
        });

        match feed_read_failure_of(lost_call_again(CoreCallName::ReadFeed)) {
            FeedReadOutcome::MaybeAcknowledged(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallAgain);
            }
            other => panic!("unexpected feed read outcome: {other:?}"),
        }
        assert_defect("feed.read", || {
            let _ =
                feed_read_failure_of(lost_repeat(CoreCallName::ReadFeed, LostCallKeying::Unkeyed));
        });
    }
}
