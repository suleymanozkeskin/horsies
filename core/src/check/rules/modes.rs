//! The rule that the worker serves every execution mode that the definitions
//! use.
//!
//! A queued task and a workflow version run in one execution mode. A worker
//! profile serves a mode when it runs children of that mode, or, for a shared
//! mode, when it runs isolated children (the claim plan routes the shared
//! rows to the isolated budget). A mode with no route is not claimed by the
//! worker, so its rows wait for another worker.
//!
//! And the rule that a worker whose shared child processes have no connection
//! for database steps serves no workflow version that runs one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::Found;
use crate::check::{CheckProblemCode, DefinitionSite};
use perennial_core_model::check_words::declared::DeclaredDefinitions;
use perennial_core_model::client_settings::worker_settings::{
    DatabaseStepConnectionsSetting, SharedProcessesSettings, WorkerSettings,
};
use perennial_core_model::core::config::queue::DEFAULT_QUEUE_NAME;
use perennial_core_model::core::declarations::{TaskKind, WaitTarget};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::worker_manifest::{
    DatabaseStepModes, DatabaseStepUse, Isolated, Queues, SharedAsync, SharedThread,
    WorkerProfileManifest,
};
use perennial_core_store::broker::claim_plan::{ClaimPlan, ClaimRoute};

/// How many definition names the detail of one problem lists.
const DEFINITION_NAMES_LISTED: usize = 3;

/// Which execution modes a definition on a served queue needs, with the
/// names of the definitions of each mode.
struct ModeNeeds {
    isolated: Vec<String>,
    shared_async: Vec<String>,
    shared_thread: Vec<String>,
}

impl ModeNeeds {
    fn names_of(&mut self, mode: ExecutionMode) -> &mut Vec<String> {
        match mode {
            ExecutionMode::Isolated => &mut self.isolated,
            ExecutionMode::SharedAsync => &mut self.shared_async,
            ExecutionMode::SharedThread => &mut self.shared_thread,
        }
    }
}

/// The claim plan of the children that a profile starts. Pure.
fn claim_plan_of(profile: &WorkerProfileManifest) -> ClaimPlan {
    let isolated = match profile.isolated {
        Isolated::Children { .. } => 1,
        Isolated::NoChildren => 0,
    };
    let shared_async = match profile.shared_async {
        SharedAsync::Children { .. } => 1,
        SharedAsync::NoChildren => 0,
    };
    let shared_thread = match profile.shared_thread {
        SharedThread::Children { .. } => 1,
        SharedThread::NoChildren => 0,
    };
    ClaimPlan::for_children(isolated, shared_async, shared_thread)
}

fn queue_is_served(queues: &Queues, queue_name: &str) -> bool {
    match queues {
        Queues::Default => queue_name == DEFAULT_QUEUE_NAME,
        Queues::Custom { queues } => queues.iter().any(|queue| queue.name == queue_name),
    }
}

/// The modes of the queued tasks and workflow versions on a queue that the
/// worker serves. Pure.
fn needs_of(defs: &DeclaredDefinitions, queues: &Queues) -> ModeNeeds {
    let mut needs = ModeNeeds {
        isolated: Vec::new(),
        shared_async: Vec::new(),
        shared_thread: Vec::new(),
    };
    for task in &defs.tasks {
        if let (Some(queue), Some(mode)) = (task.queue_name(), task.execution_mode()) {
            if queue_is_served(queues, queue) {
                needs.names_of(mode).push(format!("task {}", task.name));
            }
        }
    }
    for version in &defs.workflow_versions {
        if queue_is_served(queues, version.resolved_wake_up_queue()) {
            needs.names_of(version.execution_mode).push(format!(
                "workflow {} version {}",
                version.workflow_name, version.version
            ));
        }
    }
    needs
}

fn problem_of_mode(
    profile_name: &str,
    mode: ExecutionMode,
    names: &[String],
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    let listed: Vec<&str> = names
        .iter()
        .take(DEFINITION_NAMES_LISTED)
        .map(String::as_str)
        .collect();
    let more = names.len().saturating_sub(DEFINITION_NAMES_LISTED);
    found.add(
        CheckProblemCode::WorkerHasNoSeatForTaskMode,
        &format!("worker profile {profile_name}"),
        &format!(
            "the profile runs no child for the mode {mode}, and no isolated child serves it; \
             {count} definition(s) need it: {listed}{more}",
            count = names.len(),
            listed = listed.join(", "),
            more = if more == 0 {
                String::new()
            } else {
                format!(" and {more} more")
            },
        ),
        worker_site.location(),
    );
}

/// Adds a problem for each execution mode that the definitions on a served
/// queue use and that the profile of the worker (`profile_name`, the one
/// profile that the worker settings of a client give) cannot serve.
pub(super) fn mode_problems(
    profile_name: &str,
    profile: &WorkerProfileManifest,
    queues: &Queues,
    defs: &DeclaredDefinitions,
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    let needs = needs_of(defs, queues);
    let plan = claim_plan_of(profile);
    for (mode, names) in [
        (ExecutionMode::Isolated, &needs.isolated),
        (ExecutionMode::SharedAsync, &needs.shared_async),
        (ExecutionMode::SharedThread, &needs.shared_thread),
    ] {
        match (plan.route(mode), names.is_empty()) {
            (ClaimRoute::NotServed, false) => {
                problem_of_mode(profile_name, mode, names, worker_site, found);
            }
            (ClaimRoute::NotServed, true) | (ClaimRoute::ServedBy(_), _) => {}
        }
    }
}

/// The workflow versions of the mode `mode` that list a database step task,
/// each by its name and version. Pure.
fn versions_with_database_steps(defs: &DeclaredDefinitions, mode: ExecutionMode) -> Vec<String> {
    let runs_one = |targets: &[WaitTarget]| {
        targets.iter().any(|target| match target {
            WaitTarget::Task(name) => defs
                .task(name)
                .is_some_and(|task| task.kind() == TaskKind::DatabaseStep),
            WaitTarget::Workflow(_) => false,
        })
    };
    defs.workflow_versions
        .iter()
        .filter(|version| version.execution_mode == mode && runs_one(&version.step_definitions))
        .map(|version| {
            format!(
                "workflow {} version {}",
                version.workflow_name, version.version
            )
        })
        .collect()
}

/// The shared modes whose workflow versions run database steps, with the pool
/// size `database_pool_size` of the database settings. Pure.
pub(super) fn database_step_modes(
    defs: &DeclaredDefinitions,
    database_pool_size: u32,
) -> DatabaseStepModes {
    let used = |mode| match versions_with_database_steps(defs, mode).is_empty() {
        true => DatabaseStepUse::RunsNone,
        false => DatabaseStepUse::RunsDatabaseSteps,
    };
    DatabaseStepModes {
        shared_async: used(ExecutionMode::SharedAsync),
        shared_thread: used(ExecutionMode::SharedThread),
        database_pool_size,
    }
}

/// Adds a problem for each shared mode whose child processes the worker
/// settings give no connection for database steps, when a workflow version of
/// the mode runs one: the steps would take the connections that every other
/// wake-up of the child process writes with.
pub(super) fn database_step_problems(
    worker: &WorkerSettings,
    defs: &DeclaredDefinitions,
    worker_site: &DefinitionSite,
    found: &mut Found,
) {
    for (mode, settings) in [
        (ExecutionMode::SharedAsync, worker.shared_async),
        (ExecutionMode::SharedThread, worker.shared_thread),
    ] {
        let SharedProcessesSettings::Processes(processes) = settings else {
            continue;
        };
        match processes.database_step_connections {
            DatabaseStepConnectionsSetting::PerProcess(0) => {}
            DatabaseStepConnectionsSetting::PerProcess(1..)
            | DatabaseStepConnectionsSetting::FromDefinitions => continue,
        }
        let versions = versions_with_database_steps(defs, mode);
        if versions.is_empty() {
            continue;
        }
        let listed: Vec<&str> = versions
            .iter()
            .take(DEFINITION_NAMES_LISTED)
            .map(String::as_str)
            .collect();
        found.add(
            CheckProblemCode::WorkerHasNoDatabaseStepConnections,
            &format!("worker profile {}", worker.name),
            &format!(
                "database_step_connections is 0 for the mode {mode}, and {count} workflow \
                 version(s) of the mode run a database step: {listed}",
                count = versions.len(),
                listed = listed.join(", "),
            ),
            worker_site.location(),
        );
    }
}
