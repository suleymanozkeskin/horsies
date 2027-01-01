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

use super::{
    AloneBecause, LiveFinding, RegistryConflict, ScheduleSetDifferences, StoredValueReader,
    SynchronousReplicationGap, TaskReference,
};
use crate::check::{
    CheckProblem, CheckProblemCode, CheckSeverity, LiveCheckProblems, NoSourceCause, ProblemList,
    ProblemLocation,
};
use crate::client::ConfigSites;
use chrono::{DateTime, Utc};
use perennial_core_durable::host::StoredValueOwner;
use perennial_core_model::check_words::declared::{
    DeclaredCodeSchedules, DeclaredDefinitions, DeclaredNumber,
};
use perennial_core_model::core::id_texts::TaskRunIdText;
use perennial_core_model::events::held_call_codes::code_text;
use perennial_core_operations::client_calls::idle_timeout::idle_timeout_problem;
use perennial_core_operations::client_calls::planner_settings::planner_settings_problem;
use perennial_core_operations::client_calls::server_identity::{
    server_identity_problem, UrlOfTheApp,
};
use perennial_core_store::broker::ops::health::whole_seconds;
use perennial_core_store::broker::ops::refused_calls::RefusedHeldCalls;
use perennial_core_store::broker::ops::server_settings::IdleTimeoutFinding;
use perennial_core_store::broker::ops::value_compression::PglzCause;
use perennial_core_store::broker::task_placements::FoundBy;

/// The current build's declared definitions and configuration sites, used to
/// place a live finding at the site of its subject. An absent part is not
/// captured.
#[derive(Debug, Clone, Copy)]
pub struct LiveSites<'a> {
    definitions: Option<&'a DeclaredDefinitions>,
    config: Option<&'a ConfigSites>,
}

impl<'a> LiveSites<'a> {
    /// Sites with no definitions and no configuration.
    pub const fn empty() -> Self {
        Self {
            definitions: None,
            config: None,
        }
    }

    /// The sites of `definitions` and `config`. Pure.
    pub const fn of(definitions: &'a DeclaredDefinitions, config: &'a ConfigSites) -> Self {
        Self {
            definitions: Some(definitions),
            config: Some(config),
        }
    }

    fn not_captured() -> ProblemLocation {
        ProblemLocation::no_source(NoSourceCause::NotCaptured)
    }

    fn definitions_list(&self) -> ProblemLocation {
        self.definitions
            .map_or_else(Self::not_captured, |defs| defs.site.location())
    }

    fn task(&self, name: &str) -> ProblemLocation {
        self.definitions
            .and_then(|defs| defs.task(name))
            .map_or_else(Self::not_captured, |task| task.site.location())
    }

    fn workflow(&self, name: &str) -> ProblemLocation {
        self.definitions
            .and_then(|defs| defs.workflow(name))
            .map_or_else(Self::not_captured, |workflow| workflow.site.location())
    }

    fn version(&self, workflow: &str, version: i16) -> ProblemLocation {
        let version = DeclaredNumber::Whole(i64::from(version));
        self.definitions
            .and_then(|defs| defs.workflow_version(workflow, &version))
            .map_or_else(Self::not_captured, |entry| entry.site.location())
    }

    fn run_limit(&self, name: &str) -> ProblemLocation {
        self.definitions
            .and_then(|defs| defs.run_limit(name))
            .map_or_else(Self::not_captured, |limit| limit.site.location())
    }

    fn schedule(&self, name: &str) -> ProblemLocation {
        self.definitions
            .and_then(|defs| defs.code_schedule(name))
            .map_or_else(Self::not_captured, |schedule| schedule.site.location())
    }

    fn schedule_set(&self) -> ProblemLocation {
        match self.definitions.map(|defs| &defs.code_schedules) {
            Some(DeclaredCodeSchedules::Set(set)) => set.site.location(),
            Some(DeclaredCodeSchedules::NoSet) | None => Self::not_captured(),
        }
    }

    fn cluster_settings(&self) -> ProblemLocation {
        self.definitions.map_or_else(Self::not_captured, |defs| {
            defs.cluster_settings.site.location()
        })
    }

    fn worker(&self) -> ProblemLocation {
        self.config
            .map_or_else(Self::not_captured, |config| config.worker.location())
    }

    fn codec(&self) -> ProblemLocation {
        self.config
            .map_or_else(Self::not_captured, |config| config.codec.location())
    }

    fn url_of_the_app(&self, url: &UrlOfTheApp) -> ProblemLocation {
        match url {
            UrlOfTheApp::Database | UrlOfTheApp::Session => self
                .config
                .map_or_else(Self::not_captured, |config| config.database.location()),
            UrlOfTheApp::AppDatabase(name) => self.app_database(name.as_str()),
        }
    }

    fn app_database(&self, name: &str) -> ProblemLocation {
        self.config.map_or_else(Self::not_captured, |config| {
            config.app_database(name).location()
        })
    }
}

/// The check problems of `findings`, in the order of the findings; none when
/// there is no finding. A list above the bound of a check keeps its first
/// problems. Pure.
pub fn live_problems_of_all(
    findings: &[LiveFinding],
    sites: &LiveSites<'_>,
) -> Option<LiveCheckProblems> {
    let problems: Vec<CheckProblem> = findings
        .iter()
        .map(|finding| live_problems_of(finding, sites))
        .collect();
    ProblemList::first_of(problems)
        .ok()
        .map(|(list, _omitted)| LiveCheckProblems { problems: list })
}

fn problem(
    code: CheckProblemCode,
    subject: &str,
    detail: &str,
    location: ProblemLocation,
) -> CheckProblem {
    CheckProblem::new(code, CheckSeverity::Problem, subject, detail, location)
}

fn advice(
    code: CheckProblemCode,
    subject: &str,
    detail: &str,
    location: ProblemLocation,
) -> CheckProblem {
    CheckProblem::new(code, CheckSeverity::Finding, subject, detail, location)
}

/// The refused held calls in words: the total, the window and the count of each
/// code. Pure.
pub(super) fn refused_calls_text(refused: &RefusedHeldCalls) -> String {
    let total: u64 = refused.by_code.iter().map(|count| count.calls).sum();
    let codes: Vec<String> = refused
        .by_code
        .iter()
        .map(|count| format!("{} {}", code_text(count.refusal), count.calls))
        .collect();
    format!(
        "{total} held calls were refused at their apply in the last {} minutes, and their runs \
         were not made: {}",
        refused.window.as_secs() / 60,
        codes.join(", ")
    )
}

/// The owner of a stored value, as the subject of a problem names it. Pure.
pub(super) fn owner_subject(owner: &StoredValueOwner) -> String {
    match owner {
        StoredValueOwner::TaskOutcome(name) => format!("task {}", name.as_str()),
        StoredValueOwner::WorkflowOutcome { name, version } => {
            format!("workflow {} version {}", name.as_str(), version.get())
        }
        StoredValueOwner::TaskInput(name) => format!("task {} input", name.as_str()),
        StoredValueOwner::WorkflowInput { name, version } => {
            format!("workflow {} version {} input", name.as_str(), version.get())
        }
        StoredValueOwner::DurableStepOutcome {
            function,
            version,
            step,
        } => format!(
            "workflow {} version {} step {}",
            function.as_str(),
            version.get(),
            step.as_str()
        ),
    }
}

fn owner_location(owner: &StoredValueOwner, sites: &LiveSites<'_>) -> ProblemLocation {
    match owner {
        StoredValueOwner::TaskOutcome(name) | StoredValueOwner::TaskInput(name) => {
            sites.task(name.as_str())
        }
        StoredValueOwner::WorkflowOutcome { name, version }
        | StoredValueOwner::WorkflowInput { name, version } => {
            sites.version(name.as_str(), version.get())
        }
        StoredValueOwner::DurableStepOutcome {
            function, version, ..
        } => sites.version(function.as_str(), version.get()),
    }
}

/// The differences of a schedule set, one part for each list that has a name.
/// Pure.
fn schedule_differences_text(differences: &ScheduleSetDifferences) -> String {
    let ScheduleSetDifferences {
        only_registered,
        only_declared,
        other_definition,
    } = differences;
    [
        ("only that worker lists", only_registered),
        ("only this build lists", only_declared),
        ("both list with another definition", other_definition),
    ]
    .into_iter()
    .filter(|(_, names)| !names.is_empty())
    .map(|(what, names)| format!("{what} {}", names.join(", ")))
    .collect::<Vec<String>>()
    .join("; ")
}

fn conflict_problem(conflict: &RegistryConflict, sites: &LiveSites<'_>) -> CheckProblem {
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
            sites.run_limit(limit),
        ),
        RegistryConflict::TaskRunLimit { task, detail } => problem(
            CheckProblemCode::TaskRunLimitConflict,
            task,
            detail,
            sites.task(task),
        ),
        RegistryConflict::ScheduleNameOwnedByData { schedule } => problem(
            CheckProblemCode::ScheduleNameOwnedByData,
            schedule,
            "the name belongs to a schedule that an operator made",
            sites.schedule(schedule),
        ),
        RegistryConflict::ScheduleNameOwnedByOtherSet {
            schedule,
            declared_set,
            owner_set,
        } => problem(
            CheckProblemCode::ScheduleNameOwnedByOtherSet,
            schedule,
            &format!(
                "this build lists it in the schedule set `{declared_set}`; it belongs to the \
                 schedule set `{owner_set}`"
            ),
            sites.schedule(schedule),
        ),
        RegistryConflict::WorkflowForm {
            workflow,
            stored,
            declared,
        } => problem(
            CheckProblemCode::WorkflowFormConflict,
            &format!("workflow {workflow}"),
            &format!(
                "`form`: stored {stored:?}, declared {declared:?}; every version keeps the stored \
                 form, so give the workflow of the other form a new name"
            ),
            sites.workflow(workflow),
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
            sites.version(workflow, *version),
        ),
        RegistryConflict::EndHookTargetMaximum { rows } => problem(
            CheckProblemCode::EndHookTargetMaximumReached,
            "end hook targets",
            &format!("the run hooks of this build make {rows} target rows"),
            sites.definitions_list(),
        ),
    }
}

/// The check problem of one finding. Pure.
#[expect(
    clippy::too_many_lines,
    reason = "one arm for each finding of the closed list; each arm only names its code, subject, detail and location"
)]
pub fn live_problems_of(finding: &LiveFinding, sites: &LiveSites<'_>) -> CheckProblem {
    let removed = || ProblemLocation::no_source(NoSourceCause::RemovedFromThisBuild);
    let server_setting = || ProblemLocation::no_source(NoSourceCause::ServerSetting);
    let runtime_state = || ProblemLocation::no_source(NoSourceCause::RuntimeState);
    match finding {
        LiveFinding::VersionDroppedWithOpenRuns {
            workflow,
            version,
            open_runs,
        } => problem(
            CheckProblemCode::VersionWithOpenRunsRemoved,
            &format!("workflow {workflow} version {version}"),
            &format!("{open_runs} open runs; this build does not declare the version"),
            removed(),
        ),
        LiveFinding::SignalRemovedWhileAwaited {
            workflow,
            signal,
            awaiting_runs,
        } => problem(
            CheckProblemCode::AwaitedSignalRemoved,
            &format!("workflow {workflow} signal {signal}"),
            &format!("{awaiting_runs} runs await it; this build does not declare it"),
            removed(),
        ),
        LiveFinding::SignalMatchKeyRuleDiffers {
            workflow,
            signal,
            stored,
            declared,
        } => advice(
            CheckProblemCode::SignalMatchKeyRuleChanged,
            &format!("workflow {workflow} signal {signal}"),
            &format!(
                "the registry holds the match key rule {}, this build declares {}",
                stored.word(),
                declared.word()
            ),
            sites.workflow(workflow),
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
            removed(),
        ),
        LiveFinding::GraphBuilderRemoved {
            workflow,
            version,
            unbuilt_runs,
        } => problem(
            CheckProblemCode::GraphBuilderRemovedWithUnbuiltRuns,
            &format!("workflow {workflow} version {version}"),
            &format!("{unbuilt_runs} runs wait to be built; this build has no builder"),
            removed(),
        ),
        LiveFinding::RunLimitMaxOpenDiffersFromSeed {
            limit,
            live_max_open,
            seed_max_open,
        } => advice(
            CheckProblemCode::RunLimitLiveMaxOpenDiffersFromInitial,
            limit,
            &format!("live max_open {live_max_open}, seed of this build {seed_max_open}"),
            sites.run_limit(limit),
        ),
        LiveFinding::ValueCodecCannotDecode {
            task_run_id, cause, ..
        } => problem(
            CheckProblemCode::ValueCodecCannotDecode,
            &format!("task run {task_run_id}"),
            &cause.to_string(),
            sites.codec(),
        ),
        LiveFinding::SeparateDatabaseIsEngineDatabase { database } => problem(
            CheckProblemCode::AppDatabaseIsEngineDatabase,
            database.as_str(),
            "the app database is the Perennial database itself",
            sites.app_database(database.as_str()),
        ),
        LiveFinding::AppOutboxTableMissing { database } => problem(
            CheckProblemCode::AppDatabaseOutboxMissing,
            database.as_str(),
            "the database has no outbox table",
            sites.app_database(database.as_str()),
        ),
        LiveFinding::AppDatabaseUnreadable { database, cause } => problem(
            CheckProblemCode::AppDatabaseUnreadable,
            database.as_str(),
            cause,
            sites.app_database(database.as_str()),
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
            sites.worker(),
        ),
        LiveFinding::ConnectionLimitUnreadable { server, cause } => advice(
            CheckProblemCode::ServerConnectionLimitUnreadable,
            server,
            cause,
            server_setting(),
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
            sites.cluster_settings(),
        ),
        LiveFinding::WaitingWorkOnUnservedRoute { queue, execution } => advice(
            CheckProblemCode::WaitingWorkOnUnservedRoute,
            &format!("queue {queue} {execution}"),
            "work waits and no live worker serves the route",
            runtime_state(),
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
            runtime_state(),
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
            server_setting(),
        ),
        LiveFinding::ServerDefaultIsolationNotReadCommitted { level } => advice(
            CheckProblemCode::ServerDefaultIsolationNotReadCommitted,
            "server",
            &format!(
                "default_transaction_isolation is {}: the statements that `tx.now` and \
                 `tx.after_commit` run in your transaction take its level, and it has this one \
                 when it names none; Perennial sets the level of its own transactions",
                level.setting_text()
            ),
            server_setting(),
        ),
        LiveFinding::StatementTimeoutOff => advice(
            CheckProblemCode::StatementTimeoutOff,
            "server",
            "statement_timeout is 0 and the connections go through a transaction pooler: nothing \
             ends a statement whose caller waits no more, for example one that waits for a lock",
            server_setting(),
        ),
        LiveFinding::PooledSessionLacksPlannerSettings { lacking } => {
            planner_settings_problem(lacking)
        }
        LiveFinding::DatabaseServerIdentityNotVerified { server } => {
            server_identity_problem(server, sites.url_of_the_app(&server.url))
        }
        LiveFinding::ValueCompressionWithoutLz4 { cause } => advice(
            CheckProblemCode::ValueCompressionWithoutLz4,
            "server",
            &match cause {
                PglzCause::ServerHasNoLz4 => "this server is built without lz4: long stored \
                     values are compressed with pglz, which writes and reads them slower"
                    .to_owned(),
                PglzCause::ColumnsWithoutLz4 { columns } => format!(
                    "{columns} value columns of the Perennial schema have no lz4 setting, and this \
                     server has lz4: their long values are compressed with pglz, which writes and \
                     reads them slower"
                ),
            },
            server_setting(),
        ),
        LiveFinding::IdleTransactionTimeoutOff => idle_timeout_problem(IdleTimeoutFinding::Off),
        LiveFinding::IdleTransactionTimeoutNotBelowWakeUpTimeLimit {
            idle_timeout,
            wake_up_time_limit,
        } => idle_timeout_problem(IdleTimeoutFinding::NotBelowWakeUpTimeLimit {
            idle_timeout: *idle_timeout,
            wake_up_time_limit: *wake_up_time_limit,
        }),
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
            sites.task(task),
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
            sites.task(task),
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
            sites.cluster_settings(),
        ),
        LiveFinding::WorkersDisagreeOnSchedules {
            schedule_set,
            differences,
            registered_by,
        } => advice(
            CheckProblemCode::WorkersDisagreeOnSchedules,
            schedule_set,
            &format!(
                "live worker {registered_by} registered other schedules of the set: {}",
                schedule_differences_text(differences)
            ),
            sites.schedule_set(),
        ),
        LiveFinding::ChildProcessExitNotSeen {
            worker_id,
            child_pid,
        } => advice(
            CheckProblemCode::ChildProcessExitNotSeen,
            &format!("worker {worker_id}"),
            &format!("child process {child_pid} was killed and its exit was not seen"),
            runtime_state(),
        ),
        LiveFinding::AppDatabaseRelayWithoutListen {
            worker_id,
            database,
            since,
        } => advice(
            CheckProblemCode::AppDatabaseRelayWithoutListen,
            database,
            &format!(
                "the relay on worker {worker_id} polls and has no LISTEN since {}; the worker \
                 tries it again",
                whole_seconds(*since)
            ),
            runtime_state(),
        ),
        LiveFinding::HeldCallsRefused { refused } => advice(
            CheckProblemCode::HeldCallsRefused,
            "held calls",
            &refused_calls_text(refused),
            runtime_state(),
        ),
        LiveFinding::TaskRunsAlone {
            task,
            because,
            since,
        } => advice(
            CheckProblemCode::TaskRunsAlone,
            task,
            &alone_detail(because, *since),
            sites.task(task),
        ),
        LiveFinding::TaskRunsWithoutLiveWorker { task, task_runs } => advice(
            CheckProblemCode::TaskRunsWithoutLiveWorker,
            task,
            &format!("{task_runs} task runs wait, and the worker that registered the task is dead"),
            runtime_state(),
        ),
        LiveFinding::RegistryConflict(conflict) => conflict_problem(conflict, sites),
        LiveFinding::AppOutboxSchemaOld { database, detail } => problem(
            CheckProblemCode::AppDatabaseOutboxSchemaOld,
            database.as_str(),
            detail,
            sites.app_database(database.as_str()),
        ),
        LiveFinding::AppOutboxOfAnotherInstallation { database, detail } => problem(
            CheckProblemCode::AppDatabaseOutboxOfAnotherInstallation,
            database.as_str(),
            detail,
            sites.app_database(database.as_str()),
        ),
        LiveFinding::StoredOutcomeTypeChanged {
            owner,
            run_id,
            reader,
            detail,
        } => {
            // A run that is open is quarantined on the value. When no run reads
            // it any more, the deploy stops nothing.
            let of_severity = match reader {
                StoredValueReader::OpenRun => problem,
                StoredValueReader::NoOpenRun => advice,
            };
            of_severity(
                CheckProblemCode::StoredOutcomeTypeChanged,
                &owner_subject(owner),
                &format!("run {run_id}: {}", detail.as_str()),
                owner_location(owner, sites),
            )
        }
        LiveFinding::ScheduleStoredInputDoesNotFit { schedule, detail } => problem(
            CheckProblemCode::ScheduleStoredInputDoesNotFit,
            schedule,
            detail.as_str(),
            sites.schedule(schedule),
        ),
        LiveFinding::BuilderWithPendingChildChanged {
            workflow,
            version,
            workflow_run_id,
        } => problem(
            CheckProblemCode::BuilderWithPendingChildChanged,
            &format!("workflow {workflow} version {version}"),
            &format!("run {workflow_run_id} has a pending child and another graph shape"),
            sites.version(workflow, *version),
        ),
    }
}

/// The detail of a task whose attempts run alone. Pure.
fn alone_detail(because: &AloneBecause, since: DateTime<Utc>) -> String {
    let since = since.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    match because {
        AloneBecause::Found { by, run } => {
            let run = TaskRunIdText(*run)
                .to_text()
                .unwrap_or_else(|_| run.to_string());
            let what = match by {
                FoundBy::CrashedAlone => "it crashed its child process in run",
                FoundBy::BlockedEventLoop => {
                    "it blocked the event loop of its child process in run"
                }
                FoundBy::Stuck => "its body did not stop in run",
                FoundBy::PassedMemoryLimitAlone => {
                    "it passed the memory limit of its child process in run"
                }
            };
            format!("{what} {run}, so each of its runs runs alone since {since}")
        }
        AloneBecause::SetByOperator { reason } => {
            format!("an operator set it, so each of its runs runs alone since {since}: {reason}")
        }
    }
}
