//! The operator calls: run lists, workers, registered workflows and the database time.

use horsies_core::operations::commands::types::VersionNumber;
use horsies_core::operations::ops::{
    DrainWorker, ListRuns, NotCompletedEnd, OpenTaskState, ReadDatabaseTime,
    ReadRegisteredWorkflow, RunFilter as CoreRunFilter, RunListCursor, RunPageScan, RunsBefore,
    TaskRunScope, TaskTarget, WorkflowRunScope, WorkflowTarget,
};
use horsies_core::operations::wire::families::feed_ops::{
    DrainWorkerRequest, ListRunsRequest, ReasonWire, RegisteredWorkflowRequest, VersionWire,
};

use crate::app::*;
use crate::link::Link;
use crate::refusal_map::{
    any_refusal_of_struct, refusal_of, refusal_of_repairable, AnyRefusal, FromAnyRefusal,
};
use crate::registry::ListKind;
use crate::results::*;
use crate::runs::*;
use crate::wire;

fn invalid<R: FromAnyRefusal>(invalid: InvalidCall) -> R {
    any_refusal_of_struct(AnyRefusal::InvalidCall(invalid))
}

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
                RunId::Task(id) => {
                    horsies_core::operations::ops::RunSubject::TaskRun(id.to_core().uuid())
                }
                RunId::Workflow(id) => {
                    horsies_core::operations::ops::RunSubject::WorkflowRun(id.to_core().uuid())
                }
            },
        },
    }
}

pub(crate) async fn list_runs(
    link: &Link,
    filter: RunFilter,
    page: PageRequest,
) -> Result<RunPage, InfrastructureRefusal> {
    let after = match &page.after {
        None => None,
        Some(cursor) => match RunListCursor::parse(cursor.as_text()) {
            Ok(cursor) => Some(cursor),
            Err(error) => {
                return Err(invalid(wire::invalid_call(
                    CallName::ListRuns,
                    crate::results::InvalidCallCode::CursorOfAnotherList,
                    "after",
                    error.to_string(),
                )))
            }
        },
    };
    let page_size = match wire::int_of(CallName::ListRuns, "page.size", i64::from(page.size)) {
        Ok(size) => size,
        Err(refused) => return Err(invalid(refused)),
    };
    let request = ListRunsRequest {
        filter: core_filter_of(&filter),
        page_size,
        after,
    };
    match link.run::<ListRuns>(request).await {
        Ok(answer) => Ok(RunPage {
            items: answer
                .items
                .iter()
                .map(crate::convert::run_summary_of)
                .collect(),
            next_page: answer
                .next_after
                .map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text()))),
            position: FeedPosition::of_core(answer.position),
            scan_limit_reached: matches!(answer.scan, RunPageScan::ScanLimitReached),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn drain_worker(
    link: &Link,
    worker: &WorkerId,
    reason: &str,
) -> Result<CommandApplied, DrainError> {
    let reason = match wire::operator_reason(CallName::DrainWorker, reason) {
        Ok(reason) => reason,
        Err(refused) => return Err(invalid(refused)),
    };
    match link
        .run::<DrainWorker>(DrainWorkerRequest {
            worker: worker.to_core(),
            reason: ReasonWire(reason),
        })
        .await
    {
        Ok(applied) => Ok(crate::convert::command_applied_of(applied)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &crate::repair::applied(CallName::DrainWorker),
        )),
    }
}

pub(crate) async fn registered_workflow(
    link: &Link,
    name: &str,
    version: Option<u16>,
) -> Result<RegisteredWorkflow, InfrastructureRefusal> {
    let call = CallName::RegisteredWorkflow;
    let name =
        wire::registered_name(call, "name", name).map_err(invalid::<InfrastructureRefusal>)?;
    let version = match version {
        None => None,
        Some(number) => match VersionNumber::new(number) {
            Ok(number) => Some(VersionWire(number)),
            Err(refused) => {
                let (code, field) = refused.invalid_call();
                return Err(invalid(wire::invalid_call(
                    call,
                    crate::mirror::invalid_call_code_of_core(code),
                    &field.text(horsies_core::client::ClientFamily::Rust),
                    refused.to_string(),
                )));
            }
        },
    };
    match link
        .run::<ReadRegisteredWorkflow>(RegisteredWorkflowRequest { name, version })
        .await
    {
        Ok(found) => Ok(RegisteredWorkflow {
            name: found.name,
            versions: found
                .versions
                .into_iter()
                .map(|version| RegisteredVersion {
                    version: match u16::try_from(version.version) {
                        Ok(number) => number,
                        Err(_) => crate::link::defect(
                            "registered_workflow".to_owned(),
                            format!("a stored version {} is below zero", version.version),
                        ),
                    },
                    queue: version.queue,
                    execution: crate::convert::execution_kind_of_mode(version.execution),
                    registered_at: version.registered_at,
                })
                .collect(),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn database_time(
    link: &Link,
) -> Result<chrono::DateTime<chrono::Utc>, ServiceRefusal> {
    match link.run::<ReadDatabaseTime>(ReadDatabaseTime).await {
        Ok(time) => Ok(time),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Feed
// ---------------------------------------------------------------------------------------------------------------------

fn feed_reader_name(
    call: CallName,
    name: &str,
) -> Result<horsies_core::operations::feed::FeedReaderName, InvalidCall> {
    horsies_core::operations::feed::FeedReaderName::parse(name).map_err(|error| {
        wire::invalid_call(
            call,
            InvalidCallCode::TextSizeOutOfRange,
            "name",
            error.to_string(),
        )
    })
}

fn feed_max_lag(
    call: CallName,
    max_lag: std::time::Duration,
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

pub(crate) async fn feed_register(
    link: &Link,
    name: &str,
    start: FeedStart,
    max_lag: std::time::Duration,
) -> Result<FeedReaderRegistered, FeedError> {
    use horsies_core::operations::feed::{FeedStartAt, RegisterFeedReader};

    let call = CallName::RegisterFeedReader;
    let name = feed_reader_name(call, name).map_err(invalid::<FeedError>)?;
    let max_lag = feed_max_lag(call, max_lag).map_err(invalid::<FeedError>)?;
    let start = match start {
        FeedStart::Now => FeedStartAt::Now,
        FeedStart::Oldest => FeedStartAt::Oldest,
        FeedStart::After(pos) => FeedStartAt::After(pos.to_core()),
    };
    match link
        .run::<RegisterFeedReader>(RegisterFeedReader {
            name,
            start,
            max_lag,
        })
        .await
    {
        Ok(registered) => Ok(FeedReaderRegistered {
            position: FeedPosition::of_core(registered.position),
            already_registered: registered.already_registered,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn feed_unregister(
    link: &Link,
    name: &str,
) -> Result<FeedReaderRemoved, FeedError> {
    use horsies_core::operations::feed::UnregisterFeedReader;

    let name =
        feed_reader_name(CallName::UnregisterFeedReader, name).map_err(invalid::<FeedError>)?;
    match link
        .run::<UnregisterFeedReader>(UnregisterFeedReader { name })
        .await
    {
        Ok(removed) => Ok(FeedReaderRemoved {
            already_absent: removed.already_absent,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn feed_read(
    link: &Link,
    name: &str,
    after: &FeedPosition,
    max_wait: std::time::Duration,
) -> Result<FeedRead, FeedReadError> {
    use horsies_core::operations::feed::{FeedReadAnswer, ReadFeed};

    let call = CallName::ReadFeed;
    let name = feed_reader_name(call, name).map_err(invalid::<FeedReadError>)?;
    let max_wait = wire::max_wait(call, max_wait).map_err(invalid::<FeedReadError>)?;
    match link
        .run::<ReadFeed>(ReadFeed {
            name,
            after: after.to_core(),
            max_wait,
        })
        .await
    {
        Ok(FeedReadAnswer::Empty { position }) => Ok(FeedRead::Empty {
            position: FeedPosition::of_core(position),
        }),
        Ok(FeedReadAnswer::Window(window)) => Ok(FeedRead::Window {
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
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn feed_current_position(link: &Link) -> Result<FeedPosition, ServiceRefusal> {
    use horsies_core::operations::feed::ReadFeedPosition;

    match link.run::<ReadFeedPosition>(ReadFeedPosition).await {
        Ok(position) => Ok(FeedPosition::of_core(position)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Ops: health, check_live, replay_test, on_notice, web_ui
// ---------------------------------------------------------------------------------------------------------------------

fn worker_state_of(state: horsies_core::operations::ops::WorkerStateOfRow) -> WorkerStateCode {
    use horsies_core::operations::ops::WorkerStateOfRow;
    match state {
        WorkerStateOfRow::Live => WorkerStateCode::Live,
        WorkerStateOfRow::DrainRequested { .. } => WorkerStateCode::DrainRequested,
        WorkerStateOfRow::DeclaredDead { .. } => WorkerStateCode::DeclaredDead,
    }
}

fn telemetry_state_of(state: horsies_core::operations::ops::TelemetryState) -> TelemetryState {
    use horsies_core::operations::ops::TelemetryState as CoreTelemetry;
    match state {
        CoreTelemetry::Off => TelemetryState::Off,
        CoreTelemetry::Binding => TelemetryState::Binding,
        CoreTelemetry::Serving => TelemetryState::Serving,
        CoreTelemetry::Down => TelemetryState::Down,
    }
}

fn child_state_of(state: horsies_core::operations::ops::ChildState) -> ChildProcessState {
    use horsies_core::operations::ops::ChildState;
    match state {
        ChildState::Serving => ChildProcessState::Serving,
        ChildState::Draining => ChildProcessState::Draining,
        ChildState::Killed => ChildProcessState::KilledExitNotSeen,
    }
}

fn health_check_name_of(name: horsies_core::operations::ops::HealthCheckName) -> HealthCheckName {
    use horsies_core::operations::ops::HealthCheckName as CoreName;
    match name {
        CoreName::Schema => HealthCheckName::Schema,
        CoreName::FutureIdRanges => HealthCheckName::FutureIdRanges,
        CoreName::FeedReaderLag => HealthCheckName::FeedReaderLag,
        CoreName::TaskBodyMissing => HealthCheckName::TaskBodyMissing,
        CoreName::FeedSequencerLag => HealthCheckName::FeedSequencerLag,
        CoreName::PinnedRanges => HealthCheckName::PinnedRanges,
        CoreName::EndingRuns => HealthCheckName::EndingRuns,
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
    use horsies_core::operations::ops::WorkerEntry as CoreEntry;
    match entry {
        CoreEntry::NotYetReported(worker) => WorkerEntry::WithoutSnapshot {
            id: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(worker.worker_id)),
            state: worker_state_of(worker.state),
            started_at: worker.started_at,
            last_beat_at: worker.last_beat_at,
        },
        CoreEntry::Reported(worker) => {
            let snap = worker.snapshot;
            let seats_busy = snap.seats_busy();
            let seats_total = crate::link::narrowed::<_, u32>("calls_ops.rs", snap.seats.total());
            WorkerEntry::Reported(WorkerFacts {
                id: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(worker.worker_id)),
                profile: snap.profile,
                state: worker_state_of(worker.state),
                hostname: snap.hostname,
                pid: crate::link::narrowed::<_, u32>("calls_ops.rs", snap.pid),
                started_at: worker.started_at,
                snapshot_at: snap.snapshot_at,
                last_beat_at: worker.last_beat_at,
                memory_bytes: snap.memory_bytes.and_then(|v| u64::try_from(v).ok()),
                children_memory_bytes: snap
                    .children_memory_bytes
                    .and_then(|v| u64::try_from(v).ok()),
                cpu_millicores: snap.cpu_millicores.and_then(|v| u32::try_from(v).ok()),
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
                        pid: crate::link::narrowed::<_, u32>("calls_ops.rs", child.pid),
                        mode: crate::convert::execution_kind_of_mode(child.mode),
                        state: child_state_of(child.state),
                        occupants: crate::link::narrowed::<_, u32>("calls_ops.rs", child.occupants),
                        stuck: crate::link::narrowed::<_, u32>(
                            "calls_ops.rs",
                            child.stuck_occupants,
                        ),
                    })
                    .collect(),
                child_process_count: snap.child_process_count,
            })
        }
    }
}

pub(crate) async fn health(link: &Link) -> Result<HealthReport, ServiceRefusal> {
    use horsies_core::operations::ops::ReadHealth;
    use horsies_core::operations::wire::families::feed_ops::NoArguments;

    match link.run::<ReadHealth>(NoArguments {}).await {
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

pub(crate) async fn check_live(link: &Link) -> Result<LiveCheck, ServiceRefusal> {
    use horsies_core::operations::ops::check_live::{CheckLive, LiveCheck as CoreLiveCheck};
    use horsies_core::operations::wire::families::feed_ops::NoArguments;

    match link.run::<CheckLive>(NoArguments {}).await {
        Ok(CoreLiveCheck::Passed(passed, _installation)) => Ok(LiveCheck::Passed(CheckPassed {
            definitions: passed.definitions,
            builders_run: passed.builders_run,
        })),
        Ok(CoreLiveCheck::Problems(problems, _installation)) => Ok(LiveCheck::Problems(
            problems
                .problems
                .problems()
                .iter()
                .map(crate::checks::config_problem_of)
                .collect(),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn replay_test(
    link: &Link,
    max_runs: u32,
) -> Result<ReplayReport, InfrastructureRefusal> {
    use horsies_core::operations::ops::replay_test::{
        ReplayCouldNotTestReason as CoreReason, ReplayReachedStep, ReplayTest, REPLAY_RUNS_MAXIMUM,
        REPLAY_RUNS_MINIMUM,
    };
    use horsies_core::operations::wire::families::feed_ops::ReplayTestRequest;

    let max_runs_wire =
        wire::int::<{ REPLAY_RUNS_MINIMUM as i64 }, { REPLAY_RUNS_MAXIMUM as i64 }>(
            CallName::ReplayTest,
            "max_runs",
            i64::from(max_runs),
        )
        .map_err(invalid::<InfrastructureRefusal>)?;
    match link
        .run::<ReplayTest>(ReplayTestRequest {
            max_runs: max_runs_wire,
        })
        .await
    {
        Ok(report) => Ok(ReplayReport {
            tested: report.tested,
            not_tested: report.not_tested,
            groups: report
                .groups
                .into_iter()
                .map(|group| ReplayQuarantineGroup {
                    workflow_name: group.workflow_name,
                    workflow_version: crate::link::narrowed::<_, u16>(
                        "calls_ops.rs",
                        group.workflow_version,
                    ),
                    first_difference: group.first_difference,
                    runs: group
                        .runs
                        .into_iter()
                        .map(|id| {
                            WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))
                        })
                        .collect(),
                    total: group.total,
                })
                .collect(),
            could_not_test: report
                .could_not_test
                .into_iter()
                .map(|group| ReplayCouldNotTestGroup {
                    workflow_name: group.workflow_name,
                    workflow_version: crate::link::narrowed::<_, u16>(
                        "calls_ops.rs",
                        group.workflow_version,
                    ),
                    step: match group.step {
                        ReplayReachedStep::NoStepReached => ReplayStopStep::NoStepReached,
                        ReplayReachedStep::Step(n) => ReplayStopStep::Step(n),
                    },
                    reason: match group.reason {
                        CoreReason::NoBodyInThisBuild => {
                            ReplayCouldNotTestReason::NoBodyInThisBuild
                        }
                        CoreReason::ReadFailed => ReplayCouldNotTestReason::ReadFailed,
                        CoreReason::RunEndedDuringTest => {
                            ReplayCouldNotTestReason::RunEndedDuringTest
                        }
                        CoreReason::BodyCallRefused => ReplayCouldNotTestReason::BodyCallRefused,
                        CoreReason::RecordUnreadable => ReplayCouldNotTestReason::RecordUnreadable,
                    },
                    runs: group
                        .runs
                        .into_iter()
                        .map(|id| {
                            WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))
                        })
                        .collect(),
                    total: group.total,
                })
                .collect(),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) fn on_notice(
    shared: &ClientShared,
    handler: impl Fn(&FeedEvent) + Send + Sync + 'static,
) {
    let index = shared
        .notice_counter
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let name = format!("on_notice_{}", index + 1);
    let handler = std::sync::Arc::new(handler);
    let child_handler = std::sync::Arc::clone(&handler);
    let child_name = name.clone();
    let result = crate::link::with_v9_defects_sync(|| {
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
    let mut child_set = shared
        .notice_handlers
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let _ = child_set.add_blocking::<horsies_core::events::FeedNotice>(child_name, move |notice| {
        let event = crate::events_map::feed_event_of_notice(&notice);
        child_handler(&event);
        Ok(())
    });
}

pub(crate) fn web_ui_handler(link: &Link, allow_commands: bool) -> horsies_core::web::WebHandler {
    horsies_core::web::WebHandler::from_client(link.core_arc(), allow_commands)
}

pub(crate) async fn web_ui_handle(
    handler: &horsies_core::web::WebHandler,
    allow_commands: bool,
    method: &str,
    path: &str,
) -> (u16, String) {
    use horsies_core::web::{AccessGrant, AccessNeed, Bytes, Method, RequestParts, Verdict};

    let Ok(http_method) = Method::from_bytes(method.as_bytes()) else {
        return (400, format!("invalid HTTP method: {method:?}"));
    };
    let (path_only, raw_query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q.to_owned())),
        None => (path, None),
    };
    let access = handler.route_access(&http_method, path_only);
    let grant = match access.need {
        AccessNeed::Public => AccessGrant {
            view: Verdict::NotAsked,
            act: Verdict::NotAsked,
        },
        AccessNeed::View => AccessGrant {
            view: Verdict::Allowed,
            act: Verdict::NotAsked,
        },
        AccessNeed::ViewReportAct | AccessNeed::ViewAndAct => AccessGrant {
            view: Verdict::Allowed,
            act: if allow_commands {
                Verdict::Allowed
            } else {
                Verdict::Refused
            },
        },
    };
    let request = RequestParts {
        method: http_method,
        path: path_only.to_owned(),
        raw_query,
        intent_header: None,
        content_type: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let response = crate::link::with_v9_defects(handler.handle(request, grant)).await;
    (
        response.status.as_u16(),
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}
