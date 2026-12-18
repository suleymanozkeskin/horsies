//! The two entries of the static check: `check_definitions`, which reads the
//! definitions, and `check_client`, which also reads the config and is the
//! only builder of a [`CheckedClient`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::client_family::ClientFamily;
use crate::check::client_problem::ClientCheckProblem;
use crate::check::merge::merge_problems;
use crate::broker::registries::QueueDeclaration;
use crate::check::rules::{
    config_problems, definition_problems, queue_priority_problems, DefinitionsUnderCheck,
};
use crate::check::{
    BuiltBlueprint, CheckPassed, CheckProblem, CheckSeverity, CheckedClient, ClientInputs,
    DurableBodyScan, InvalidConfig, ProblemList, TaskCheckDeclaration, WakeUpTimeLimit,
    CHECK_PROBLEM_LIST_MAXIMUM,
};
use crate::client::config::CheckedWorker;
use crate::client::ClientConfig;
use crate::host::AppCode;
use crate::worker::from_manifest::AppDefinitions;

/// What `check_definitions` reads.
pub struct DefinitionInputs<'a> {
    pub family: ClientFamily,
    pub definitions: &'a AppDefinitions,
    pub code: &'a AppCode,
    /// The graphs that the builders gave for their check inputs.
    pub blueprints: &'a [BuiltBlueprint],
    /// The retry, timeout and error codes of each task.
    pub task_checks: &'a [TaskCheckDeclaration],
    /// The scan of the body of each durable function version.
    pub body_scans: &'a [DurableBodyScan],
    /// The problems of the checks that only the host can run.
    pub host_problems: &'a [ClientCheckProblem],
}

/// The host problems as the check lists them. `check` lists every one;
/// `create` lists the ones that block it.
fn listed_host_problems(
    host_problems: &[ClientCheckProblem],
    only_blocking: bool,
) -> Vec<CheckProblem> {
    host_problems
        .iter()
        .map(ClientCheckProblem::listed)
        .filter(|problem| !only_blocking || problem.severity == CheckSeverity::Problem)
        .collect()
}

/// What the check answers for the merged `problems`: the invalid answer when
/// one of them blocks `create`, and the findings alone when none does. Pure.
fn blocked_or_findings(problems: Vec<CheckProblem>) -> Result<Vec<CheckProblem>, InvalidConfig> {
    let blocks = problems
        .iter()
        .any(|problem| problem.severity == CheckSeverity::Problem);
    if !blocks {
        return Ok(problems
            .into_iter()
            .take(CHECK_PROBLEM_LIST_MAXIMUM)
            .collect());
    }
    match invalid_config_of(problems) {
        Some(invalid) => Err(invalid),
        None => unreachable!("a list with a blocking problem is not empty"),
    }
}

/// The invalid answer of `problems`, or none when the list is empty. The list
/// keeps its first problems when it is above the bound of a check.
fn invalid_config_of(problems: Vec<CheckProblem>) -> Option<InvalidConfig> {
    ProblemList::first_of(problems)
        .ok()
        .map(|(list, _omitted)| InvalidConfig { problems: list })
}

/// The wake-up time limit of the worker that the check built, or none
/// without a worker (or with a worker whose settings were refused: the
/// check reports those).
fn wake_up_time_limit_of(worker: Option<&CheckedWorker>) -> WakeUpTimeLimit {
    match worker {
        Some(CheckedWorker::Worker(manifest)) => WakeUpTimeLimit::OfWorker(Duration::from_micros(
            manifest.recovery.wake_up_time_limit_micros.0.get(),
        )),
        Some(CheckedWorker::NoWorker) | None => WakeUpTimeLimit::NoWorker,
    }
}

fn count_of(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

/// Checks the definitions without the config: the static rules of the core and
/// the problems that the host passes in.
///
/// Pure. Reads no file, no variable and no database.
///
/// Errors: [`InvalidConfig`] with every problem and every finding, in the
/// order of [`merge_problems`], when at least one problem blocks `create`.
/// A list of findings alone is not an error: [`CheckPassed::findings`] holds
/// them.
///
/// # Panics
///
/// When a blueprint has a structure that no builder of a client makes.
pub fn check_definitions(input: &DefinitionInputs<'_>) -> Result<CheckPassed, InvalidConfig> {
    let core = definition_problems(&DefinitionsUnderCheck {
        family: input.family,
        definitions: input.definitions,
        code: input.code,
        blueprints: input.blueprints,
        task_checks: input.task_checks,
        body_scans: input.body_scans,
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    });
    let merged = merge_problems(core, listed_host_problems(input.host_problems, false));
    let findings = blocked_or_findings(merged)?;
    Ok(CheckPassed {
        definitions: count_of(
            input.definitions.tasks.len()
                + input.definitions.workflow_versions.len()
                + input.definitions.code_schedules.len(),
        ),
        builders_run: count_of(input.blueprints.len()),
        findings,
    })
}

/// Checks the config and the definitions of a client, and builds the checked
/// inputs that `create` takes. It is the only builder of a [`CheckedClient`].
///
/// Pure. Reads no file, no variable and no database.
///
/// Errors: [`InvalidConfig`] with the problems of the config, of the
/// definitions and of the host, in the order of [`merge_problems`]. A
/// finding of the host does not stop it.
///
/// # Panics
///
/// When a blueprint has a structure that no builder of a client makes.
pub fn check_client(inputs: ClientInputs) -> Result<CheckedClient, InvalidConfig> {
    let ClientInputs {
        family,
        config,
        definitions,
        code,
        host_problems,
        blueprints,
        task_checks,
        body_scans,
    } = inputs;
    let (built, mut problems) = config_problems(&config, &definitions);
    problems.extend(definition_problems(&DefinitionsUnderCheck {
        family,
        definitions: &definitions,
        code: &code,
        blueprints: &blueprints,
        task_checks: &task_checks,
        body_scans: &body_scans,
        wake_up_time_limit: wake_up_time_limit_of(built.worker.as_ref()),
    }));
    let merged = merge_problems(problems, listed_host_problems(&host_problems, true));
    if let Some(invalid) = invalid_config_of(merged) {
        return Err(invalid);
    }
    let (Some(connect), Some(worker)) = (built.connect, built.worker) else {
        panic!("the database and worker settings parse when the check found no problem");
    };
    let checked = ClientConfig::of_checked(config, connect, worker);
    Ok(CheckedClient::new(family, checked, definitions, code))
}

/// Checks a client as [`check_client`] does, and the queues that a worker of
/// the same process registers (the test runtime, whose queues do not come from
/// the worker settings).
///
/// Pure. Reads no file, no variable and no database.
///
/// Errors: [`InvalidConfig`] with the problems of [`check_client`] and
/// `VALUE_OUT_OF_BOUND` for each queue priority outside 1 to 100, in the order
/// of [`merge_problems`].
///
/// # Panics
///
/// As [`check_client`].
pub fn check_client_with_queues(
    inputs: ClientInputs,
    queues: &[QueueDeclaration],
) -> Result<CheckedClient, InvalidConfig> {
    let queue_problems = queue_priority_problems(queues);
    match (check_client(inputs), queue_problems.is_empty()) {
        (Ok(checked), true) => Ok(checked),
        (Err(invalid), true) => Err(invalid),
        (Ok(_checked), false) => Err(invalid_of(queue_problems)),
        (Err(invalid), false) => Err(invalid_of(merge_problems(
            invalid.problems.problems().to_vec(),
            queue_problems,
        ))),
    }
}

/// The invalid answer of a list that holds at least one problem.
fn invalid_of(problems: Vec<CheckProblem>) -> InvalidConfig {
    match invalid_config_of(problems) {
        Some(invalid) => invalid,
        None => unreachable!("a list with a problem is not empty"),
    }
}
