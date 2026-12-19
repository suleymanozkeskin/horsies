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
mod found;
mod graphs;
mod modes;
mod names;
mod record_unions;
mod references;
mod scans;
mod tasks;
mod values;
mod wait_cycle;

pub(crate) use found::Found;
pub(crate) use graphs::{route_of, BlueprintProblemRoute};
pub use values::schedule_pattern_text_problems;
pub(crate) use wait_cycle::closing_limit_edges;

use crate::broker::client_family::ClientFamily;
use crate::check::{
    BuiltBlueprint, CheckProblem, DurableBodyScan, RecordUnionDeclaration, TaskCheckDeclaration,
    WakeUpTimeLimit,
};
use crate::client::config::CheckedWorker;
use crate::client::{ClientConfigData, ConnectInputs};
use crate::host::AppCode;
use crate::worker::from_manifest::AppDefinitions;

/// What the definition rules read.
pub(crate) struct DefinitionsUnderCheck<'a> {
    pub family: ClientFamily,
    pub definitions: &'a AppDefinitions,
    pub code: &'a AppCode,
    pub blueprints: &'a [BuiltBlueprint],
    pub task_checks: &'a [TaskCheckDeclaration],
    pub body_scans: &'a [DurableBodyScan],
    /// The record unions of the declared types, sent by the client that read them.
    pub record_unions: &'a [RecordUnionDeclaration],
    /// The wake-up time limit of the worker of the config; none for a check of
    /// definitions alone.
    pub wake_up_time_limit: WakeUpTimeLimit,
}

/// The problems of the definitions, in the order of the rule groups: names,
/// values, references, graphs.
pub(crate) fn definition_problems(input: &DefinitionsUnderCheck<'_>) -> Vec<CheckProblem> {
    let defs = input.definitions;
    let mut found = Found::none();
    names::name_problems(defs, &mut found);
    names::repeated_name_problems(defs, &mut found);
    names::list_size_problems(defs, &mut found);
    names::error_code_problems(defs, &mut found);
    values::bound_problems(defs, &mut found);
    values::duration_problems(defs, &mut found);
    values::size_and_count_problems(defs, &mut found);
    tasks::retry_code_problems(defs, input.task_checks, &mut found);
    references::listed_problems(defs, &mut found);
    references::signal_problems(defs, &mut found);
    references::run_limit_scope_problems(defs, &mut found);
    references::end_hook_cycle_problems(defs, &mut found);
    wait_cycle::run_limit_wait_cycle_problems(defs, &mut found);
    references::execution_mode_problems(defs, input.code, input.family, &mut found);
    references::implementation_problems(defs, input.code, &mut found);
    scans::scan_problems(input, &mut found);
    record_unions::record_union_problems(input.record_unions, &mut found);
    graphs::blueprint_problems(defs, input.blueprints, &mut found);
    found.into_problems()
}

/// What the check of the config built: the parsed database settings and
/// the worker with its manifest, each when it has no problem.
pub(crate) struct ConfigUnderCheck {
    pub(crate) connect: Option<ConnectInputs>,
    pub(crate) worker: Option<CheckedWorker>,
}

/// The problems of the config, and what the check built of it.
pub(crate) fn config_problems(
    config: &ClientConfigData,
    defs: &AppDefinitions,
) -> (ConfigUnderCheck, Vec<CheckProblem>) {
    let mut found = Found::none();
    let connect = config::database_problems(config, &mut found);
    let worker = connect
        .as_ref()
        .and_then(|connect| config::worker_problems(config, connect, defs, &mut found));
    (ConfigUnderCheck { connect, worker }, found.into_problems())
}
