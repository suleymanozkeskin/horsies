//! The check of a config and its definitions, and the conversion of its problems to the v9 types.

use horsies_core::check::{
    check_client, CheckProblem, CheckSeverity as CoreSeverity, CheckedClient, ClientInputs,
    InvalidConfig as CoreInvalidConfig,
};
use horsies_core::client::ClientFamily;
use horsies_core::host::{AppCode, AppCodec, ChildCommand};

use crate::app::{CheckSeverity, Config, ConfigProblem, InvalidConfig};
use crate::compile::compile;
use crate::config_data::client_config_data;
use crate::registry::Registry;
use crate::results::CheckProblemCodeFallback;

/// The v9 problem of a core check problem. A core code that the Rust client does not list keeps its text in the detail.
pub(crate) fn config_problem_of(problem: &CheckProblem) -> ConfigProblem {
    let detail = problem.detail.as_str();
    let (code, detail) = match crate::mirror::check_problem_code_of_core(problem.code) {
        Some(code) => (code, detail.to_owned()),
        None => (
            CheckProblemCodeFallback::CODE,
            format!(
                "[{}] {detail}",
                horsies_core::catalog::CodeEnum::wire_value(&problem.code)
            ),
        ),
    };
    ConfigProblem {
        code,
        severity: match problem.severity {
            CoreSeverity::Problem => CheckSeverity::Problem,
            CoreSeverity::Finding => CheckSeverity::Finding,
        },
        subject: problem.subject.as_str().to_owned(),
        detail,
    }
}

pub(crate) fn invalid_config_of(problems: &[CheckProblem]) -> InvalidConfig {
    InvalidConfig {
        problems: problems.iter().map(config_problem_of).collect(),
    }
}

fn invalid_config_of_core(core: &CoreInvalidConfig) -> InvalidConfig {
    invalid_config_of(core.problems.problems())
}

/// The command that starts this binary as a child program.
fn child_command() -> Result<ChildCommand, InvalidConfig> {
    horsies_core::host::child_command().map_err(|cause| InvalidConfig {
        problems: vec![ConfigProblem {
            code: crate::results::CheckProblemCodeFallback::CODE,
            severity: CheckSeverity::Problem,
            subject: "worker".to_owned(),
            detail: format!("the path of this program is unreadable: {cause}"),
        }],
    })
}

/// Checks `config` and the definitions of `registry`: the core's check over what this client declares.
///
/// Errors: every problem of the check, at once.
pub(crate) fn check_config(
    registry: &Registry,
    config: &Config,
) -> Result<CheckedClient, InvalidConfig> {
    let cluster = config
        .worker
        .as_ref()
        .map(|worker| worker.cluster.clone())
        .unwrap_or_default();
    let compiled = compile(registry, &cluster);
    let child = child_command()?;
    let data = match client_config_data(config, registry, AppCodec::PlainValues, &child) {
        Ok(data) => data,
        Err(refused) => {
            return Err(InvalidConfig {
                problems: vec![ConfigProblem {
                    code: crate::results::CheckProblemCodeFallback::CODE,
                    severity: CheckSeverity::Problem,
                    subject: refused.subject,
                    detail: refused.detail,
                }],
            })
        }
    };
    let inputs = ClientInputs {
        family: ClientFamily::Rust,
        config: data,
        definitions: compiled.definitions,
        code: AppCode::new(compiled.parts),
        host_problems: compiled.problems,
        blueprints: Vec::new(),
        task_checks: compiled.task_checks,
        body_scans: Vec::new(),
    };
    check_client(inputs).map_err(|core| invalid_config_of_core(&core))
}
