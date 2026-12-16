//! The check of a config and its definitions, and the conversion of its problems to the v9 types.

use horsies_core::check::{
    check_client, check_definitions, merge_problems, CheckProblem, CheckSeverity as CoreSeverity, CheckedClient,
    ClientInputs, DefinitionInputs, InvalidConfig as CoreInvalidConfig,
};
use horsies_core::client::ClientFamily;
use horsies_core::host::{AppCode, ChildCommand};

use crate::app::{
    CheckPassed, CheckProblemCode, CheckSeverity, Cluster, Config, ConfigProblem, InvalidConfig,
};
use crate::compile::compile;
use crate::config_data::client_config_data;
use crate::registry::Registry;

/// The v9 problem of a core check problem.
pub(crate) fn config_problem_of(problem: &CheckProblem) -> ConfigProblem {
    ConfigProblem {
        code: crate::mirror::check_problem_code_of_core(problem.code),
        severity: match problem.severity {
            CoreSeverity::Problem => CheckSeverity::Problem,
            CoreSeverity::Finding => CheckSeverity::Finding,
        },
        subject: problem.subject.as_str().to_owned(),
        detail: problem.detail.as_str().to_owned(),
    }
}

pub(crate) fn invalid_config_of(problems: &[CheckProblem]) -> InvalidConfig {
    InvalidConfig {
        problems: problems.iter().map(config_problem_of).collect(),
    }
}

/// The answer of the core, with the refusals of the compile listed beside the problems of the core. A refusal is a
/// definition that does not convert to the data of the core, so the core did not read it.
fn answer_with_refusals<Passed>(
    core: Result<Passed, CoreInvalidConfig>,
    refusals: &[CheckProblem],
) -> Result<Passed, InvalidConfig> {
    match (core, refusals.is_empty()) {
        (Ok(passed), true) => Ok(passed),
        (Err(invalid), true) => Err(invalid_config_of(invalid.problems.problems())),
        (Ok(_passed), false) => Err(invalid_config_of(&merge_problems(
            refusals.to_vec(),
            Vec::new(),
        ))),
        (Err(invalid), false) => Err(invalid_config_of(&merge_problems(
            invalid.problems.problems().to_vec(),
            refusals.to_vec(),
        ))),
    }
}

/// The command that starts this binary as a child program.
fn child_command() -> Result<ChildCommand, InvalidConfig> {
    horsies_core::host::child_command().map_err(|cause| InvalidConfig {
        problems: vec![ConfigProblem {
            code: CheckProblemCode::ValueOutOfBound,
            severity: CheckSeverity::Problem,
            subject: "worker".to_owned(),
            detail: format!("the path of this program is unreadable: {cause}"),
        }],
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
    });
    answer_with_refusals(answer, &compiled.refusals)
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
            return Err(InvalidConfig {
                problems: vec![ConfigProblem {
                    code: CheckProblemCode::ValueOutOfBound,
                    severity: CheckSeverity::Problem,
                    subject: refused.subject,
                    detail: refused.detail,
                }],
            })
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
    answer_with_refusals(check_client(inputs), &refusals)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::TimeZone;
    use chrono_tz::UTC;
    use serde::{Deserialize, Serialize};

    use crate::{
        check, Attempt, CheckProblemCode, Definitions, DurableFunction,
        DurableFunctionDefinitionSpec, EndHook, Execution, Graph, GraphBuilder,
        GraphDefinitionSpec, GraphEnd, InvalidCallCode, NoError, OutcomeUnknown, PublishedValue,
        Queue, Retention, Retry, RunEndHookInput, RunLimit, Schedule, SchedulePattern, Signal,
        Task, TaskDefinitionSpec, WhenFull, WorkflowContext, WorkflowExecution, WorkflowResult,
    };

    const Q: Queue = Queue::new("default", 10);
    const LIMIT: RunLimit = RunLimit::new("per_tenant", 4, WhenFull::Refuse);
    const SIG_A: Signal<String, std::convert::Infallible> = Signal::new("ping", 8);
    const SIG_A_DIFF: Signal<String, std::convert::Infallible> = Signal::new("ping", 16);
    const PUB_STAGE: PublishedValue<String> = PublishedValue::new("stage");

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct WorkIn {
        tenant: String,
    }

    struct GoodTask;
    impl Task for GoodTask {
        const NAME: &'static str = "good_task";
        type Input = WorkIn;
        type Output = u32;
        type Error = NoError;
        fn spec() -> TaskDefinitionSpec<Self> {
            TaskDefinitionSpec::new(
                Execution::shared_async(Q, Duration::from_secs(5)),
                Duration::from_secs(30),
                Retry::none(),
                Retention::days(7),
            )
            .publish(PUB_STAGE)
            .run_limit(LIMIT.per_key("tenant", |i: &WorkIn| i.tenant.clone()))
        }
        async fn run(_attempt: Attempt, _input: Self::Input) -> Result<Self::Output, Self::Error> {
            Ok(1)
        }
    }

    struct HookTask;
    impl Task for HookTask {
        const NAME: &'static str = "hook_task";
        type Input = RunEndHookInput<WorkIn, u32, NoError>;
        type Output = ();
        type Error = NoError;
        fn spec() -> TaskDefinitionSpec<Self> {
            TaskDefinitionSpec::new(
                Execution::shared_async(Q, Duration::from_secs(5)),
                Duration::from_secs(30),
                Retry::none(),
                Retention::days(7),
            )
        }
        async fn run(_attempt: Attempt, _input: Self::Input) -> Result<Self::Output, Self::Error> {
            Ok(())
        }
    }

    struct GoodDurableV1;
    impl DurableFunction for GoodDurableV1 {
        const NAME: &'static str = "good_durable";
        const VERSION: u16 = 1;
        type Input = WorkIn;
        type Output = u32;
        type Error = NoError;
        fn spec() -> DurableFunctionDefinitionSpec<Self> {
            DurableFunctionDefinitionSpec::new(
                WorkflowExecution::shared_async(Q),
                Some(Duration::from_secs(600)),
                Retention::days(14),
            )
            .signal(SIG_A)
            .publish(PUB_STAGE)
            .end_hook(EndHook::task(
                HookTask::definition(),
                Some(Duration::from_secs(60)),
            ))
            .waits_on(GoodTask::definition())
        }
        async fn run(_ctx: WorkflowContext, _input: Self::Input) -> WorkflowResult<u32, NoError> {
            WorkflowResult::Completed(1)
        }
    }

    struct GoodDurableV2ConflictSignal;
    impl DurableFunction for GoodDurableV2ConflictSignal {
        const NAME: &'static str = "good_durable";
        const VERSION: u16 = 2;
        type Input = WorkIn;
        type Output = u32;
        type Error = NoError;
        fn spec() -> DurableFunctionDefinitionSpec<Self> {
            DurableFunctionDefinitionSpec::new(
                WorkflowExecution::shared_async(Q),
                Some(Duration::from_secs(600)),
                Retention::days(14),
            )
            .signal(SIG_A_DIFF)
        }
        async fn run(_ctx: WorkflowContext, _input: Self::Input) -> WorkflowResult<u32, NoError> {
            WorkflowResult::Completed(2)
        }
    }

    struct SameNameGraph;
    impl Graph for SameNameGraph {
        const NAME: &'static str = "good_durable";
        const VERSION: u16 = 2;
        type Input = WorkIn;
        type Output = u32;
        fn spec() -> GraphDefinitionSpec<Self> {
            GraphDefinitionSpec::new(
                WorkflowExecution::shared_async(Q),
                Some(Duration::from_secs(600)),
                Retention::days(14),
                (
                    WorkIn {
                        tenant: "a".to_owned(),
                    },
                    Vec::new(),
                ),
            )
        }
        fn build(_g: &mut GraphBuilder, _input: Self::Input) -> GraphEnd<Self::Output> {
            unreachable!("not run in unit test")
        }
    }

    #[test]
    fn check_accepts_full_definitions_set() {
        let defs = Definitions::new()
            .task::<GoodTask>()
            .task::<HookTask>()
            .durable_function::<GoodDurableV1>()
            .schedule(
                Schedule::new(
                    "nightly_good",
                    GoodTask::call(WorkIn {
                        tenant: "acme".to_owned(),
                    }),
                    SchedulePattern::daily(2, 30),
                    UTC,
                    1,
                )
                .priority(5)
                .deadline_after(Duration::from_secs(120)),
            );
        let passed = check(&defs).expect("valid definitions pass check");
        assert_eq!(passed.definitions, 4);
    }

    #[test]
    fn check_reports_workflow_form_mismatch_and_signal_buffer_conflict() {
        let form_mismatch = Definitions::new()
            .task::<GoodTask>()
            .task::<HookTask>()
            .durable_function::<GoodDurableV1>()
            .graph::<SameNameGraph>();
        let err = check(&form_mismatch).expect_err("form mismatch must fail check");
        assert!(err
            .problems
            .iter()
            .any(|p| p.code == CheckProblemCode::WorkflowFormMismatch));

        let signal_conflict = Definitions::new()
            .task::<GoodTask>()
            .task::<HookTask>()
            .durable_function::<GoodDurableV1>()
            .durable_function::<GoodDurableV2ConflictSignal>();
        let err = check(&signal_conflict).expect_err("signal buffer conflict must fail check");
        assert!(err
            .problems
            .iter()
            .any(|p| p.code == CheckProblemCode::SignalBufferLimitConflict));
    }

    #[derive(Debug, Clone, Deserialize)]
    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("this value cannot encode"))
        }
    }

    struct UnencodableGraph;
    impl Graph for UnencodableGraph {
        const NAME: &'static str = "unencodable_graph";
        const VERSION: u16 = 1;
        type Input = Unencodable;
        type Output = u32;
        fn spec() -> GraphDefinitionSpec<Self> {
            GraphDefinitionSpec::new(
                WorkflowExecution::shared_async(Q),
                Some(Duration::from_secs(600)),
                Retention::days(14),
                (Unencodable, Vec::new()),
            )
        }
        fn build(_g: &mut GraphBuilder, _input: Self::Input) -> GraphEnd<Self::Output> {
            unreachable!("not run in unit test")
        }
    }

    #[test]
    fn check_reports_a_check_input_that_does_not_encode_with_its_own_code_and_subject() {
        let defs = Definitions::new()
            .task::<GoodTask>()
            .graph::<UnencodableGraph>();
        let err = check(&defs).expect_err("a check input that does not encode must fail check");
        let listed: Vec<(CheckProblemCode, &str)> = err
            .problems
            .iter()
            .map(|p| (p.code, p.subject.as_str()))
            .collect();
        assert_eq!(
            listed,
            vec![(
                CheckProblemCode::GraphCheckInputDoesNotEncode,
                "workflow unencodable_graph version 1 check input 0"
            )]
        );
    }

    #[test]
    fn check_refuses_delay_on_schedule_target() {
        let defs = Definitions::new()
            .task::<GoodTask>()
            .schedule(Schedule::new(
                "bad_sched",
                GoodTask::call(WorkIn {
                    tenant: "acme".to_owned(),
                })
                .delay(Duration::from_secs(10)),
                SchedulePattern::hourly(0, 0),
                UTC,
                1,
            ));
        let err = check(&defs).expect_err("delay on schedule target must fail check");
        assert!(err
            .problems
            .iter()
            .any(|p| p.code == CheckProblemCode::ValueOutOfBound));
    }

    #[test]
    fn schedule_pattern_fire_times_and_refusals() {
        let start = chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let end = chrono::Utc.with_ymd_and_hms(2026, 1, 4, 0, 0, 0).unwrap();

        let daily = SchedulePattern::daily(6, 0)
            .fire_times(UTC, start, end, 10)
            .expect("daily fire_times");
        assert_eq!(daily.len(), 3);

        let cron = SchedulePattern::cron("0 12 * * *")
            .fire_times(UTC, start, end, 2)
            .expect("cron fire_times");
        assert_eq!(cron.len(), 2);

        let bad_cron = SchedulePattern::cron("not a cron")
            .fire_times(UTC, start, end, 10)
            .expect_err("malformed cron refused");
        assert_eq!(bad_cron.code, InvalidCallCode::TextFormMalformed);

        let reversed = SchedulePattern::daily(6, 0)
            .fire_times(UTC, end, start, 10)
            .expect_err("end < start refused");
        assert_eq!(reversed.code, InvalidCallCode::DurationOutOfRange);

        let zero_limit = SchedulePattern::daily(6, 0)
            .fire_times(UTC, start, end, 0)
            .expect_err("limit 0 refused");
        assert_eq!(zero_limit.code, InvalidCallCode::CountOutOfRange);
    }

    #[test]
    fn parse_lost_call_refuses_malformed_and_wrong_kind() {
        let malformed = OutcomeUnknown::parse("not_a_token").expect_err("malformed refused");
        assert_eq!(malformed.code, InvalidCallCode::TextFormMalformed);

        let wrong_kind = GoodTask::parse_lost_send("not_a_token").expect_err("malformed refused");
        assert_eq!(wrong_kind.code, InvalidCallCode::TextFormMalformed);
    }
}
