//! The check of a config and its definitions, and the conversion of its problems to the v9 types.

use horsies_core::check::{
    CheckProblem, CheckSeverity as CoreSeverity, CheckedClient, ClientInputs, DefinitionInputs,
    InvalidConfig as CoreInvalidConfig, check_client, check_definitions, merge_problems,
};
use horsies_core::client::ClientFamily;
use horsies_core::host::{AppCode, ChildCommand};

use crate::client::{
    CheckPassed, CheckProblemCode, CheckSeverity, CheckSubject, Cluster, Config, ConfigProblem,
};
use crate::compile::compile;
use crate::config_data::client_config_data;
use crate::reasons::{CallName, InvalidConfig, ReasonSubject};
use crate::registry::Registry;

/// The problem of the client for a core check problem. A code that API v10 does not list is a defect of the core.
pub(crate) fn config_problem_of(problem: &CheckProblem) -> ConfigProblem {
    let Some(code) = crate::mirror::check_problem_code_of_core(problem.code) else {
        crate::link::defect(
            "check".to_owned(),
            format!(
                "the core gave the check problem code {:?}, which API v10 does not list",
                problem.code
            ),
        )
    };
    ConfigProblem {
        code,
        severity: match problem.severity {
            CoreSeverity::Problem => CheckSeverity::Problem,
            CoreSeverity::Finding => CheckSeverity::Finding,
        },
        subject: CheckSubject {
            text: problem.subject.as_str().to_owned(),
        },
        detail: problem.detail.as_str().to_owned(),
    }
}

/// The `InvalidConfig` of `problems`: the list, and a detail text that names every item.
pub(crate) fn invalid_config_of(call: CallName, problems: Vec<ConfigProblem>) -> InvalidConfig {
    let mut detail = format!("invalid horsies config ({} item(s))", problems.len());
    for problem in &problems {
        detail.push_str(&format!(
            "; {} [{}]: {}",
            problem.code.text(),
            problem.subject,
            problem.detail
        ));
    }
    InvalidConfig {
        problems,
        subject: ReasonSubject { call, target: None },
        detail,
    }
}

/// The answer of the core, with the refusals of the compile listed beside the problems of the core. A refusal is a
/// definition that does not convert to the data of the core, so the core did not read it.
fn answer_with_refusals<Passed>(
    call: CallName,
    core: Result<Passed, CoreInvalidConfig>,
    refusals: &[CheckProblem],
) -> Result<Passed, InvalidConfig> {
    let listed = |problems: &[CheckProblem]| problems.iter().map(config_problem_of).collect();
    match (core, refusals.is_empty()) {
        (Ok(passed), true) => Ok(passed),
        (Err(invalid), true) => Err(invalid_config_of(call, listed(invalid.problems.problems()))),
        (Ok(_passed), false) => Err(invalid_config_of(
            call,
            listed(&merge_problems(refusals.to_vec(), Vec::new())),
        )),
        (Err(invalid), false) => Err(invalid_config_of(
            call,
            listed(&merge_problems(
                invalid.problems.problems().to_vec(),
                refusals.to_vec(),
            )),
        )),
    }
}

/// The command that starts this binary as a child program.
fn child_command() -> Result<ChildCommand, InvalidConfig> {
    horsies_core::host::child_command().map_err(|cause| {
        invalid_config_of(
            CallName::Create,
            vec![ConfigProblem {
                code: CheckProblemCode::ValueOutOfBound,
                severity: CheckSeverity::Problem,
                subject: CheckSubject {
                    text: "worker".to_owned(),
                },
                detail: format!("the path of this program is unreadable: {cause}"),
            }],
        )
    })
}

/// Checks `registry` alone, with no worker and no database (`horsies::check`).
pub(crate) fn check_definitions_only(registry: &Registry) -> Result<CheckPassed, InvalidConfig> {
    let cluster = Cluster::new();
    let compiled = compile(registry, &cluster, None, None);
    let code = AppCode::new(compiled.parts);
    let inputs = DefinitionInputs {
        family: ClientFamily::Rust,
        definitions: &compiled.definitions,
        code: &code,
        blueprints: &compiled.blueprints,
        task_checks: &compiled.task_checks,
        body_scans: &[],
        host_problems: &compiled.client_problems,
    };
    let answer = check_definitions(&inputs).map(|passed| CheckPassed {
        definitions: passed.definitions,
        builders_run: passed.builders_run,
        // The core's check gives no findings yet; the body-scan findings come with the check producer of the
        // `#[horsies::workflow]` macro (waits for it).
        findings: Vec::new(),
    });
    answer_with_refusals(CallName::Check, answer, &compiled.refusals)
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
        .unwrap_or_else(Cluster::new);
    let child_start = config
        .worker
        .as_ref()
        .and_then(|worker| worker.child_process_start.as_ref());
    let compiled = compile(registry, &cluster, config.value_codec.as_ref(), child_start);
    let child = child_command()?;
    let codec = crate::bodies::app_codec_of(config.value_codec.as_ref());
    let data = match client_config_data(config, registry, codec, &child) {
        Ok(data) => data,
        Err(refused) => {
            return Err(invalid_config_of(
                CallName::Create,
                vec![ConfigProblem {
                    code: CheckProblemCode::ValueOutOfBound,
                    severity: CheckSeverity::Problem,
                    subject: CheckSubject {
                        text: refused.subject,
                    },
                    detail: refused.detail,
                }],
            ));
        }
    };
    let refusals = compiled.refusals;
    let inputs = ClientInputs {
        family: ClientFamily::Rust,
        config: data,
        definitions: compiled.definitions,
        code: AppCode::new(compiled.parts),
        host_problems: compiled.client_problems,
        blueprints: compiled.blueprints,
        task_checks: compiled.task_checks,
        body_scans: Vec::new(),
    };
    answer_with_refusals(CallName::Create, check_client(inputs), &refusals)
}
