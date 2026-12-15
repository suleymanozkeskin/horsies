//! The check problem of each live finding.
//!
//! [`live_problems_of`] is an exhaustive match: a finding that has no code
//! fails to compile. A problem blocks a deploy; a finding of severity
//! [`CheckSeverity::Finding`] is advice.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{LiveFinding, RegistryConflict, SynchronousReplicationGap, TaskReference};
use crate::check::{CheckProblem, CheckProblemCode, CheckSeverity, LiveCheckProblems, ProblemList};
use crate::host::StoredValueOwner;

/// The check problems of `findings`, in the order of the findings; none when
/// there is no finding. A list above the bound of a check keeps its first
/// problems. Pure.
pub fn live_problems_of_all(findings: &[LiveFinding]) -> Option<LiveCheckProblems> {
    let problems: Vec<CheckProblem> = findings.iter().map(live_problems_of).collect();
    ProblemList::first_of(problems)
        .ok()
        .map(|(list, _omitted)| LiveCheckProblems { problems: list })
}

fn problem(code: CheckProblemCode, subject: &str, detail: &str) -> CheckProblem {
    CheckProblem::new(code, CheckSeverity::Problem, subject, detail)
}

fn advice(code: CheckProblemCode, subject: &str, detail: &str) -> CheckProblem {
    CheckProblem::new(code, CheckSeverity::Finding, subject, detail)
}

fn owner_subject(owner: &StoredValueOwner) -> String {
    match owner {
        StoredValueOwner::TaskOutcome(name) => format!("task {}", name.as_str()),
        StoredValueOwner::WorkflowOutcome { name, version } => {
            format!("workflow {} version {}", name.as_str(), version.get())
        }
        StoredValueOwner::TaskInput(name) => format!("task {} input", name.as_str()),
        StoredValueOwner::WorkflowInput { name, version } => {
            format!("workflow {} version {} input", name.as_str(), version.get())
        }
    }
}

fn conflict_problem(conflict: &RegistryConflict) -> CheckProblem {
    match conflict {
        RegistryConflict::RunLimitDefinition {
            limit,
            field,
            stored,
            declared,
        } => problem(
            CheckProblemCode::RunLimitDefinitionConflict,
            limit,
            &format!("`{field}`: stored {stored}, declared {declared}"),
        ),
        RegistryConflict::TaskRunLimit { task, detail } => {
            problem(CheckProblemCode::TaskRunLimitConflict, task, detail)
        }
        RegistryConflict::ScheduleNameOwnedByData { schedule } => problem(
            CheckProblemCode::ScheduleNameOwnedByData,
            schedule,
            "the name belongs to a schedule that an operator made",
        ),
        RegistryConflict::VersionDefinition {
            workflow,
            version,
            field,
            detail,
        } => problem(
            CheckProblemCode::VersionDefinitionConflict,
            &format!("workflow {workflow} version {version}"),
            &format!("`{field}`: {detail}"),
        ),
        RegistryConflict::EndHookTargetMaximum { rows } => problem(
            CheckProblemCode::EndHookTargetMaximumReached,
            "end hook targets",
            &format!("the run hooks of this build make {rows} target rows"),
        ),
    }
}

/// The check problem of one finding. Pure.
#[expect(
    clippy::too_many_lines,
    reason = "one arm for each finding of the closed list; each arm only names its code, subject and detail"
)]
pub fn live_problems_of(finding: &LiveFinding) -> CheckProblem {
    match finding {
        LiveFinding::VersionDroppedWithOpenRuns {
            workflow,
            version,
            open_runs,
        } => problem(
            CheckProblemCode::VersionWithOpenRunsRemoved,
            &format!("workflow {workflow} version {version}"),
            &format!("{open_runs} open runs; this build does not declare the version"),
        ),
        LiveFinding::SignalRemovedWhileAwaited {
            workflow,
            signal,
            awaiting_runs,
        } => problem(
            CheckProblemCode::AwaitedSignalRemoved,
            &format!("workflow {workflow} signal {signal}"),
            &format!("{awaiting_runs} runs await it; this build does not declare it"),
        ),
        LiveFinding::TaskRemovedWhileReferenced {
            task,
            workflow,
            version,
            reference,
        } => problem(
            CheckProblemCode::ReferencedTaskRemoved,
            task,
            &format!(
                "workflow {workflow} version {version} {} it; this build does not declare it",
                match reference {
                    TaskReference::WaitEdge => "waits on",
                    TaskReference::Hook => "hooks",
                }
            ),
        ),
        LiveFinding::GraphBuilderRemoved {
            workflow,
            version,
            unbuilt_runs,
        } => problem(
            CheckProblemCode::GraphBuilderRemovedWithUnbuiltRuns,
            &format!("workflow {workflow} version {version}"),
            &format!("{unbuilt_runs} runs wait to be built; this build has no builder"),
        ),
        LiveFinding::RunLimitMaxOpenDiffersFromSeed {
            limit,
            live_max_open,
            seed_max_open,
        } => advice(
            CheckProblemCode::RunLimitLiveMaxOpenDiffersFromInitial,
            limit,
            &format!("live max_open {live_max_open}, seed of this build {seed_max_open}"),
        ),
        LiveFinding::ValueCodecCannotDecode {
            task_run_id, cause, ..
        } => problem(
            CheckProblemCode::ValueCodecCannotDecode,
            &format!("task run {task_run_id}"),
            &cause.to_string(),
        ),
        LiveFinding::SeparateDatabaseIsHorsiesDatabase { database } => problem(
            CheckProblemCode::AppDatabaseIsHorsiesDatabase,
            database.as_str(),
            "the app database is the horsies database itself",
        ),
        LiveFinding::AppOutboxTableMissing { database } => problem(
            CheckProblemCode::AppDatabaseOutboxMissing,
            database.as_str(),
            "the database has no outbox table",
        ),
        LiveFinding::AppDatabaseUnreadable { database, cause } => problem(
            CheckProblemCode::AppDatabaseUnreadable,
            database.as_str(),
            cause,
        ),
        LiveFinding::ConnectionBudgetExceeded {
            profile,
            server,
            needed,
            usable,
            formula,
        } => problem(
            CheckProblemCode::ConnectionsAboveServerLimit,
            &format!("profile {profile} on {server}"),
            &format!("needs {needed} connections; the server allows {usable}; {formula}"),
        ),
        LiveFinding::ConnectionLimitUnreadable { server, cause } => advice(
            CheckProblemCode::ServerConnectionLimitUnreadable,
            server,
            cause,
        ),
        LiveFinding::SharedLockTableSmallForBatches {
            needed,
            table_entries,
            other_apps_margin,
        } => advice(
            CheckProblemCode::SharedLockTableSmallForBatches,
            "lock table",
            &format!(
                "needs {needed} entries; the table has {table_entries}; margin for other apps \
                 {other_apps_margin}"
            ),
        ),
        LiveFinding::WaitingWorkOnUnservedRoute { queue, execution } => advice(
            CheckProblemCode::WaitingWorkOnUnservedRoute,
            &format!("queue {queue} {execution}"),
            "work waits and no live worker serves the route",
        ),
        LiveFinding::WaitingWorkOnRouteWithNoCapacity {
            queue,
            execution,
            workers,
        } => advice(
            CheckProblemCode::WaitingWorkOnUnservedRoute,
            &format!("queue {queue} {execution}"),
            &format!(
                "work waits and {workers} live worker(s) serve the route, but none has serving \
                 capacity (all seats are down)"
            ),
        ),
        LiveFinding::SynchronousReplicationOff { cause } => advice(
            CheckProblemCode::SynchronousReplicationOff,
            "server",
            &match cause {
                SynchronousReplicationGap::NoStandbyNames => {
                    "synchronous_standby_names names no standby: no commit waits for one".to_owned()
                }
                SynchronousReplicationGap::CommitDoesNotWait { commit } => format!(
                    "synchronous_commit is {commit:?}: a commit does not wait for the standby"
                ),
            },
        ),
        LiveFinding::IdleTransactionTimeoutOff => problem(
            CheckProblemCode::IdleTransactionTimeoutOff,
            "server",
            "idle_in_transaction_session_timeout is 0: a frozen client holds its locks",
        ),
        LiveFinding::IdleTransactionTimeoutNotBelowWakeUpTimeLimit {
            idle_timeout,
            wake_up_time_limit,
        } => problem(
            CheckProblemCode::IdleTransactionTimeoutNotBelowWakeUpTimeLimit,
            "server",
            &format!(
                "idle_in_transaction_session_timeout is {idle_timeout:?}; the wake-up time \
                 limit is {wake_up_time_limit:?}"
            ),
        ),
        LiveFinding::AutovacuumNaptimeAboveOneSecond { naptime } => advice(
            CheckProblemCode::AutovacuumNaptimeAboveOneSecond,
            "server",
            &format!("autovacuum_naptime is {naptime:?}; the limit is 1 s"),
        ),
        LiveFinding::WorkersDisagreeOnTaskMode {
            task,
            registered_mode_code,
            declared_mode,
            registered_by,
        } => advice(
            CheckProblemCode::WorkersDisagreeOnTaskMode,
            task,
            &format!(
                "live worker {registered_by} registered mode code {registered_mode_code:?}; \
                 this build declares {declared_mode:?}"
            ),
        ),
        LiveFinding::WorkersDisagreeOnTaskQueueOrOptions {
            task,
            queue_differs,
            options_differ,
            registered_by,
        } => advice(
            CheckProblemCode::WorkersDisagreeOnTaskQueueOrOptions,
            task,
            &format!(
                "live worker {registered_by} registered another queue ({queue_differs}) or other \
                 options ({options_differ})"
            ),
        ),
        LiveFinding::WorkersDisagreeOnClusterSettings {
            fields,
            registered_by,
        } => advice(
            CheckProblemCode::WorkersDisagreeOnClusterSettings,
            "cluster settings",
            &format!(
                "live worker {registered_by} registered other values of {}",
                fields.join(", ")
            ),
        ),
        LiveFinding::ChildProcessExitNotSeen {
            worker_id,
            child_pid,
        } => advice(
            CheckProblemCode::ChildProcessExitNotSeen,
            &format!("worker {worker_id}"),
            &format!("child process {child_pid} was killed and its exit was not seen"),
        ),
        LiveFinding::TaskRunsWithoutLiveWorker { task, task_runs } => advice(
            CheckProblemCode::TaskRunsWithoutLiveWorker,
            task,
            &format!("{task_runs} task runs wait, and the worker that registered the task is dead"),
        ),
        LiveFinding::RegistryConflict(conflict) => conflict_problem(conflict),
        LiveFinding::AppOutboxSchemaOld { database, detail } => problem(
            CheckProblemCode::AppDatabaseOutboxSchemaOld,
            database.as_str(),
            detail,
        ),
        LiveFinding::StoredOutcomeTypeChanged {
            owner,
            run_id,
            detail,
        } => problem(
            CheckProblemCode::StoredOutcomeTypeChanged,
            &owner_subject(owner),
            &format!("run {run_id}: {}", detail.as_str()),
        ),
        LiveFinding::ScheduleStoredInputDoesNotFit { schedule, detail } => problem(
            CheckProblemCode::ScheduleStoredInputDoesNotFit,
            schedule,
            detail.as_str(),
        ),
        LiveFinding::BuilderWithPendingChildChanged {
            workflow,
            version,
            workflow_run_id,
        } => problem(
            CheckProblemCode::BuilderWithPendingChildChanged,
            &format!("workflow {workflow} version {version}"),
            &format!("run {workflow_run_id} has a pending child and another graph shape"),
        ),
    }
}
