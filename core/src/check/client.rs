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

use crate::check::rules::{config_problems, definition_problems, DefinitionsUnderCheck};
use crate::check::{
    BuiltBlueprint, CheckPassed, CheckProblem, CheckSeverity, CheckedClient, ClientInputs,
    DurableBodyScan, InvalidConfig, ProblemList, RecordUnionDeclaration, WakeUpTimeLimit,
    CHECK_PROBLEM_LIST_MAXIMUM,
};
use crate::client::ClientConfig;
use perennial_core_durable::host::AppCode;
use perennial_core_model::check_words::client_problem::ClientCheckProblem;
use perennial_core_model::check_words::declared::DeclaredDefinitions;
use perennial_core_model::check_words::defaults::used_defaults;
use perennial_core_model::check_words::merge::merge_problems;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_operations::client_calls::config::CheckedWorker;

/// What `check_definitions` reads.
pub struct DefinitionInputs<'a> {
    pub family: ClientFamily,
    /// The definitions as the client declares them.
    pub definitions: &'a DeclaredDefinitions,
    pub code: &'a AppCode,
    /// The graphs that the builders gave for their check inputs.
    pub blueprints: &'a [BuiltBlueprint],
    /// The scan of the body of each durable function version.
    pub body_scans: &'a [DurableBodyScan],
    /// The record unions of the declared types, sent by the client that read them.
    pub record_unions: &'a [RecordUnionDeclaration],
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

/// A count of the check's definitions or builders. The definitions of one
/// app are bounded by their registry limits, far below `u32::MAX`; a larger
/// count is a defect of the caller, never a count that is cut.
fn count_of(len: usize) -> u32 {
    u32::try_from(len)
        .unwrap_or_else(|_| panic!("check::count_of: {len} entries do not fit the u32 count"))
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
/// When a blueprint has a structure that no builder of a client makes, and
/// when a declaration that no rule refuses cannot be built.
pub fn check_definitions(input: &DefinitionInputs<'_>) -> Result<CheckPassed, InvalidConfig> {
    let core = definition_problems(&DefinitionsUnderCheck {
        family: input.family,
        definitions: input.definitions,
        code: input.code,
        blueprints: input.blueprints,
        body_scans: input.body_scans,
        record_unions: input.record_unions,
        wake_up_time_limit: WakeUpTimeLimit::NoWorker,
    });
    let merged = merge_problems(
        core.problems,
        listed_host_problems(input.host_problems, false),
    );
    let findings = blocked_or_findings(merged)?;
    Ok(CheckPassed {
        definitions: count_of(
            input.definitions.tasks.len()
                + input.definitions.workflow_versions.len()
                + input.definitions.code_schedules.listed().len(),
        ),
        builders_run: count_of(input.blueprints.len()),
        findings,
        defaults: used_defaults(input.definitions),
    })
}

/// Checks the config and the definitions of a client, and builds the checked
/// inputs that `create` takes: the parsed config and the definitions that
/// registration reads. It is the only builder of a [`CheckedClient`].
///
/// Pure. Reads no file, no variable and no database.
///
/// Errors: [`InvalidConfig`] with the problems of the config, of the
/// definitions and of the host, in the order of [`merge_problems`]. A
/// finding does not stop it and is not in that list. The findings of the
/// config are in the checked inputs ([`CheckedClient::config_findings`]);
/// `check_definitions` gives the ones of the definitions and of the host.
///
/// # Panics
///
/// When a blueprint has a structure that no builder of a client makes, and
/// when a declaration that no rule refuses cannot be built (a refusal of the
/// stored-options constructor that no rule of the check reports).
pub fn check_client(inputs: ClientInputs) -> Result<CheckedClient, InvalidConfig> {
    let ClientInputs {
        family,
        config,
        definitions,
        code,
        host_problems,
        blueprints,
        body_scans,
        record_unions,
    } = inputs;
    let config_sites = config.sites.clone();
    let (built, of_the_config) = config_problems(&config, &definitions);
    let (config_findings, mut problems): (Vec<CheckProblem>, Vec<CheckProblem>) = of_the_config
        .into_iter()
        .partition(|problem| problem.severity == CheckSeverity::Finding);
    let defined = definition_problems(&DefinitionsUnderCheck {
        family,
        definitions: &definitions,
        code: &code,
        blueprints: &blueprints,
        body_scans: &body_scans,
        record_unions: &record_unions,
        wake_up_time_limit: wake_up_time_limit_of(built.worker.as_ref()),
    });
    problems.extend(defined.problems);
    let merged = merge_problems(problems, listed_host_problems(&host_problems, true));
    if let Some(invalid) = invalid_config_of(merged) {
        return Err(invalid);
    }
    let (Some(connect), Some(app_databases), Some(worker)) =
        (built.connect, built.app_databases, built.worker)
    else {
        panic!(
            "the database, app database and worker settings parse when the check found no problem"
        );
    };
    let Some(checked_definitions) = defined.checked else {
        panic!(
            "the declared definitions build when the check found no problem: \
             definition_problems refuses a declaration only with a problem"
        );
    };
    let checked = ClientConfig::of_checked(config, connect, app_databases, worker);
    Ok(CheckedClient::new(
        family,
        checked,
        checked_definitions,
        code,
        definitions,
        config_sites,
        config_findings,
    ))
}
