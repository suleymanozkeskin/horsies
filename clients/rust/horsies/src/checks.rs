//! The check of a config and its definitions, and the conversion of its problems to the v9 types.

use horsies_core::check::{
    CheckProblem, CheckSeverity as CoreSeverity, CheckedClient, ClientInputs,
    DefaultedOption as CoreDefaultedOption, DefinitionDefaults as CoreDefinitionDefaults,
    DefinitionInputs, InvalidConfig as CoreInvalidConfig, NoSourceCause as CoreNoSourceCause,
    ProblemLocation as CoreProblemLocation, SourceLocation as CoreSourceLocation, check_client,
    check_definitions, merge_problems,
};
use horsies_core::client::ClientFamily;
use horsies_core::host::{AppCode, ChildCommand};

use crate::client::{
    CheckPassed, CheckProblemCode, CheckSeverity, CheckSubject, Cluster, Config, ConfigProblem,
    DefaultedOption, DefinitionDefaults, NoSourceCause, ProblemLocation, SourceLocation,
    UsedDefault,
};
use crate::compile::{PanicStrategy, compile};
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
        location: match &problem.location {
            CoreProblemLocation::AtSource(source) => ProblemLocation::AtSource(SourceLocation {
                file: source.file().to_owned(),
                line: source.line(),
                column: source.column(),
            }),
            CoreProblemLocation::NoSource(cause) => ProblemLocation::NoSource(match cause {
                CoreNoSourceCause::ServerSetting => NoSourceCause::ServerSetting,
                CoreNoSourceCause::RuntimeState => NoSourceCause::RuntimeState,
                CoreNoSourceCause::RemovedFromThisBuild => NoSourceCause::RemovedFromThisBuild,
                CoreNoSourceCause::BuildSetting => NoSourceCause::BuildSetting,
                CoreNoSourceCause::NotCaptured => NoSourceCause::NotCaptured,
            }),
        },
    }
}

/// A client `ConfigProblem` back in core form, for rendering through the core's check report.
pub(crate) fn core_problem_of(problem: &ConfigProblem) -> CheckProblem {
    let Some(code) = crate::mirror::check_problem_code_to_core(problem.code) else {
        crate::link::defect(
            "check".to_owned(),
            format!(
                "API v10 check problem code {:?} has no core CheckProblemCode",
                problem.code
            ),
        )
    };
    let severity = match problem.severity {
        CheckSeverity::Problem => CoreSeverity::Problem,
        CheckSeverity::Finding => CoreSeverity::Finding,
    };
    let location = match &problem.location {
        ProblemLocation::AtSource(source) => {
            let source = CoreSourceLocation::new(&source.file, source.line, source.column)
                .unwrap_or_else(|cause| {
                    crate::link::defect(
                        "check".to_owned(),
                        format!(
                            "the client problem {} has an invalid source location: {cause}",
                            problem.code.text()
                        ),
                    )
                });
            CoreProblemLocation::AtSource(source)
        }
        ProblemLocation::NoSource(cause) => CoreProblemLocation::NoSource(match cause {
            NoSourceCause::ServerSetting => CoreNoSourceCause::ServerSetting,
            NoSourceCause::RuntimeState => CoreNoSourceCause::RuntimeState,
            NoSourceCause::RemovedFromThisBuild => CoreNoSourceCause::RemovedFromThisBuild,
            NoSourceCause::BuildSetting => CoreNoSourceCause::BuildSetting,
            NoSourceCause::NotCaptured => CoreNoSourceCause::NotCaptured,
        }),
    };
    CheckProblem::new(
        code,
        severity,
        &problem.subject.text,
        &problem.detail,
        location,
    )
}

/// The defaults of one definition, as the core lists them.
fn definition_defaults_of(defaults: &CoreDefinitionDefaults) -> DefinitionDefaults {
    DefinitionDefaults {
        subject: CheckSubject {
            text: defaults.subject.rendered(),
        },
        used: defaults
            .used
            .iter()
            .map(|used| UsedDefault {
                option: match used.option() {
                    CoreDefaultedOption::Queue => DefaultedOption::Queue,
                    CoreDefaultedOption::Retry => DefaultedOption::Retry,
                    CoreDefaultedOption::Retention => DefaultedOption::Retention,
                    CoreDefaultedOption::CancelGrace => DefaultedOption::CancelGrace,
                },
                value: used.value_text(),
            })
            .collect(),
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
/// problem that this client finds in what the core does not receive (`Compiled::refusals`). `findings_of` gives the
/// findings of a passed answer: with a refusal the answer is invalid, and it lists those findings beside the refusals.
fn answer_with_refusals<Passed>(
    call: CallName,
    core: Result<Passed, CoreInvalidConfig>,
    refusals: &[CheckProblem],
    findings_of: impl Fn(&Passed) -> &[CheckProblem],
) -> Result<Passed, InvalidConfig> {
    let listed = |problems: &[CheckProblem]| problems.iter().map(config_problem_of).collect();
    match (core, refusals.is_empty()) {
        (Ok(passed), true) => Ok(passed),
        (Err(invalid), true) => Err(invalid_config_of(call, listed(invalid.problems.problems()))),
        (Ok(passed), false) => Err(invalid_config_of(
            call,
            listed(&merge_problems(
                refusals.to_vec(),
                findings_of(&passed).to_vec(),
            )),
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
                location: ProblemLocation::NoSource(NoSourceCause::NotCaptured),
            }],
        )
    })
}

/// Checks `registry` alone, with no worker and no database (`horsies::check`), for a build with the panic strategy
/// `panic_strategy`.
pub(crate) fn check_definitions_only(
    registry: &Registry,
    panic_strategy: PanicStrategy,
) -> Result<CheckPassed, InvalidConfig> {
    let cluster = Cluster::new();
    let compiled = compile(registry, &cluster, None, None, panic_strategy);
    let code = AppCode::new(compiled.parts);
    let inputs = DefinitionInputs {
        family: ClientFamily::Rust,
        definitions: &compiled.definitions,
        code: &code,
        blueprints: &compiled.blueprints,
        body_scans: &compiled.body_scans,
        record_unions: &compiled.record_unions,
        host_problems: &compiled.client_problems,
    };
    let passed = answer_with_refusals(
        CallName::Check,
        check_definitions(&inputs),
        &compiled.refusals,
        |passed| passed.findings.as_slice(),
    )?;
    Ok(CheckPassed {
        definitions: passed.definitions,
        builders_run: passed.builders_run,
        findings: passed.findings.iter().map(config_problem_of).collect(),
        defaults: passed.defaults.iter().map(definition_defaults_of).collect(),
    })
}

/// Checks `config` and the definitions of `registry`: the core's check over what this client declares, for a build
/// with the panic strategy `panic_strategy`.
///
/// Errors: every problem of the check, at once.
pub(crate) fn check_config(
    registry: &Registry,
    config: &Config,
    panic_strategy: PanicStrategy,
) -> Result<CheckedClient, InvalidConfig> {
    let cluster = config.cluster();
    let child_start = config
        .worker
        .as_ref()
        .and_then(|worker| worker.child_process_start.as_ref());
    let compiled = compile(
        registry,
        &cluster,
        config.value_codec.as_ref(),
        child_start,
        panic_strategy,
    );
    let child = child_command()?;
    let codec = crate::bodies::app_codec_of(config.value_codec.as_ref());
    let data = match client_config_data(config, codec, &child) {
        Ok(data) => data,
        Err(refused) => {
            return Err(invalid_config_of(
                CallName::Create,
                vec![ConfigProblem {
                    code: refused.code,
                    severity: CheckSeverity::Problem,
                    subject: CheckSubject {
                        text: refused.subject,
                    },
                    detail: refused.detail,
                    location: ProblemLocation::NoSource(NoSourceCause::NotCaptured),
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
        body_scans: compiled.body_scans,
        record_unions: compiled.record_unions,
    };
    answer_with_refusals(CallName::Create, check_client(inputs), &refusals, |_| &[])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Cluster;
    use crate::registry::Registry;
    use horsies_core::check::{
        CheckProblemCode as CoreCheckCode, RecordLiteralField, RecordMemberShape,
        RecordUnionDeclaration,
    };

    fn member(name: &str, fields: &[&str], required: &[&str]) -> RecordMemberShape {
        RecordMemberShape {
            name: name.to_owned(),
            fields: fields.iter().map(|field| (*field).to_owned()).collect(),
            required: required.iter().map(|field| (*field).to_owned()).collect(),
            literals: Vec::new(),
        }
    }

    fn union_problems(members: Vec<RecordMemberShape>) -> Vec<CoreCheckCode> {
        let registry = Registry::new();
        let compiled = compile(
            &registry,
            &Cluster::new(),
            None,
            None,
            PanicStrategy::Unwind,
        );
        let code = AppCode::new(compiled.parts);
        let record_unions = [RecordUnionDeclaration {
            subject: "task rust_union".to_owned(),
            location: "input".to_owned(),
            members,
            site: horsies_core::check::DefinitionSite::NotCaptured,
        }];
        let inputs = DefinitionInputs {
            family: ClientFamily::Rust,
            definitions: &compiled.definitions,
            code: &code,
            blueprints: &compiled.blueprints,
            body_scans: &compiled.body_scans,
            record_unions: &record_unions,
            host_problems: &compiled.client_problems,
        };
        match check_definitions(&inputs) {
            Ok(_) => Vec::new(),
            Err(invalid) => invalid
                .problems
                .problems()
                .iter()
                .map(|problem| problem.code)
                .collect(),
        }
    }

    #[test]
    fn the_rust_check_path_refuses_two_record_members_that_a_decoder_cannot_tell_apart() {
        let codes = union_problems(vec![
            member("Left", &["path"], &["path"]),
            member("Right", &["path"], &["path"]),
        ]);
        assert_eq!(codes, vec![CoreCheckCode::RecordUnionMembersOverlap]);
        assert_eq!(
            crate::client::CheckProblemCode::RecordUnionMembersOverlap.text(),
            "RECORD_UNION_MEMBERS_OVERLAP"
        );
    }

    #[test]
    fn a_required_literal_field_with_different_values_keeps_the_rust_check_path_clear() {
        let mut left = member("A", &["kind", "x"], &["kind", "x"]);
        left.literals.push(RecordLiteralField {
            name: "kind".to_owned(),
            values: vec!["s:a".to_owned()],
        });
        let mut right = member("B", &["kind", "x"], &["kind", "x"]);
        right.literals.push(RecordLiteralField {
            name: "kind".to_owned(),
            values: vec!["s:b".to_owned()],
        });
        assert!(union_problems(vec![left, right]).is_empty());
    }

    const CAPTURED_TASK_LINE: u32 = line!() + 5;

    struct CapturedTimeoutTask;

    #[crate::task]
    impl crate::Task for CapturedTimeoutTask {
        const NAME: &'static str = "captured_timeout";
        type Input = ();
        type Output = ();
        type Error = crate::NoError;
        fn spec() -> crate::TaskSpec<Self> {
            crate::TaskSpec::new(crate::Execution::Shared, std::time::Duration::from_secs(0))
        }
        async fn run(
            _attempt: crate::Attempt,
            _input: (),
        ) -> Result<(), crate::AttemptStop<crate::NoError>> {
            Ok(())
        }
    }

    #[test]
    fn a_definition_problem_carries_the_task_impl_file_and_line() {
        let definitions = crate::Definitions::new().task::<CapturedTimeoutTask>();
        let invalid = crate::check(&definitions).expect_err("the timeout is out of bound");
        let problem = &invalid.problems[0];
        assert_eq!(problem.code, crate::CheckProblemCode::DurationNotAboveZero);
        match &problem.location {
            crate::ProblemLocation::AtSource(source) => {
                assert_eq!(source.file.as_str(), file!());
                assert_eq!(source.line, CAPTURED_TASK_LINE);
                assert!(source.column >= 1);
            }
            other => panic!("expected a source location, got {other:?}"),
        }
    }
}
