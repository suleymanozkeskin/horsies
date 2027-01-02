//! The static rules of the core: every check that reads only data (the
//! definitions, the config, the family of the client, the graphs that the
//! builders gave, and the presence of each body in the code of the app).
//!
//! Each rule is a small function that adds problems to a [`Found`]. A rule
//! never reads a file, a variable or a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod config;
mod end_hook_cycle;
mod found;
mod graphs;
mod modes;
mod names;
mod parse;
mod parse_task;
mod record_unions;
mod references;
mod scans;
mod tasks;
mod values;
mod wait_cycle;

pub(crate) use found::Found;
pub(crate) use graphs::{route_of, BlueprintProblemRoute};
pub use values::{schedule_pattern_text_problems, schedule_pattern_text_problems_at};
pub(crate) use wait_cycle::closing_limit_edges;

#[cfg(test)]
pub(crate) use config::database_problem_code as database_problem_code_for_test;

use crate::check::{
    BuiltBlueprint, CheckProblem, CheckSeverity, DurableBodyScan, RecordUnionDeclaration,
    WakeUpTimeLimit,
};
use crate::client::{ClientConfigData, ConnectInputs};
use perennial_core_durable::host::AppCode;
use perennial_core_model::check_words::declared::DeclaredDefinitions;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::app_databases::AppDatabasesManifest;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_operations::client_calls::config::CheckedWorker;

/// What the definition rules read.
pub(crate) struct DefinitionsUnderCheck<'a> {
    pub family: ClientFamily,
    pub definitions: &'a DeclaredDefinitions,
    pub code: &'a AppCode,
    pub blueprints: &'a [BuiltBlueprint],
    pub body_scans: &'a [DurableBodyScan],
    /// The record unions of the declared types, sent by the client that read them.
    pub record_unions: &'a [RecordUnionDeclaration],
    /// The wake-up time limit of the worker of the config; none for a check of
    /// definitions alone.
    pub wake_up_time_limit: WakeUpTimeLimit,
}

/// What the definition rules found: their problems, and the definitions that
/// registration reads when every number and option of the declaration is
/// inside its bound.
pub(crate) struct DefinitionsChecked {
    pub problems: Vec<CheckProblem>,
    /// None when a number or an option of the declaration is refused.
    pub checked: Option<AppDefinitions>,
}

/// The problems of the definitions, in the order of the rule groups: names,
/// values, references, graphs; and the definitions that registration reads.
///
/// # Panics
///
/// When the declaration cannot be built and no rule reported a problem: a
/// refusal of the stored-options constructor that has no rule is a defect of
/// the check.
pub(crate) fn definition_problems(input: &DefinitionsUnderCheck<'_>) -> DefinitionsChecked {
    let defs = input.definitions;
    let mut found = Found::none();
    names::name_problems(defs, &mut found);
    names::repeated_name_problems(defs, &mut found);
    names::list_size_problems(defs, &mut found);
    names::error_code_problems(defs, &mut found);
    let checked = parse::checked_definitions(defs, &mut found);
    values::time_zone_problems(defs, &mut found);
    values::size_and_count_problems(defs, &mut found);
    tasks::retry_code_problems(defs, &mut found);
    references::listed_problems(defs, &mut found);
    references::signal_problems(defs, &mut found);
    references::run_limit_scope_problems(defs, &mut found);
    end_hook_cycle::end_hook_cycle_problems(defs, input.blueprints, &mut found);
    wait_cycle::run_limit_wait_cycle_problems(defs, &mut found);
    references::execution_mode_problems(defs, input.code, input.family, &mut found);
    references::implementation_problems(defs, input.code, &mut found);
    scans::scan_problems(input, &mut found);
    record_unions::record_union_problems(input.record_unions, &mut found);
    graphs::blueprint_problems(defs, input.blueprints, &mut found);
    let problems = found.into_problems();
    let refused_by_a_problem = problems
        .iter()
        .any(|problem| problem.severity == CheckSeverity::Problem);
    assert!(
        checked.is_some() || refused_by_a_problem,
        "the declared definitions build when no rule of the check refuses them: the \
         stored-options constructor refused a task option that no rule reported"
    );
    DefinitionsChecked { problems, checked }
}

/// What the check of the config built: the parsed database settings, the
/// parsed app databases and the worker with its manifest, each when its
/// settings have a form there.
pub(crate) struct ConfigUnderCheck {
    pub(crate) connect: Option<ConnectInputs>,
    pub(crate) app_databases: Option<AppDatabasesManifest>,
    pub(crate) worker: Option<CheckedWorker>,
}

/// The problems of the config, and what the check built of it.
pub(crate) fn config_problems(
    config: &ClientConfigData,
    defs: &DeclaredDefinitions,
) -> (ConfigUnderCheck, Vec<CheckProblem>) {
    let mut found = Found::none();
    let connect = config::database_problems(config, &mut found);
    let app_databases = config::app_database_problems(config, &mut found);
    let worker = config::worker_problems(
        config,
        connect.as_ref(),
        app_databases.as_ref(),
        defs,
        &mut found,
    );
    config::telemetry_problems(config, &mut found);
    let built = ConfigUnderCheck {
        connect,
        app_databases,
        worker,
    };
    (built, found.into_problems())
}
