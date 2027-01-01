//! What `perennial::check` finds in the body of a durable function: an inline step of a task that an inline step cannot
//! run (an isolated task, a task of the other shared mode, a task with a run limit, a task that publishes values), and a
//! patch that the spec does not list. No database.

use std::marker::PhantomData;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, NoError, Patch, PublishedValue, Retry, RunDeadline, RunLimit,
    RunStop, StepError, Task, TaskSpec, TestRuntime, TestSettings, WhenFull, WorkflowContext,
    sets::TestRuntimeReason,
};

const PROGRESS: PublishedValue<u32> = PublishedValue::new("body_checks_progress");
const ONE_OPEN: RunLimit = RunLimit::new("body_checks_one_open", 1, WhenFull::Refuse);

/// A task `$task` with the spec `$spec`, and a durable function `$flow` that runs it as an inline step.
macro_rules! inline_step_of {
    ($task:ident, $flow:ident, $name:literal, $flow_name:literal, $spec:expr) => {
        struct $task;

        #[perennial::task]
        impl Task for $task {
            const NAME: &'static str = $name;
            type Input = String;
            type Output = String;
            type Error = NoError;
            fn spec() -> TaskSpec<Self> {
                $spec
            }
            async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
                Ok(input)
            }
        }

        struct $flow;

        #[perennial::workflow]
        impl DurableFunction for $flow {
            const NAME: &'static str = $flow_name;
            const VERSION: u16 = 1;
            type Input = String;
            type Output = String;
            type Error = NoError;
            fn spec() -> DurableFunctionSpec<Self> {
                DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            }
            async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
                let ended: Result<String, StepError<NoError>> =
                    ctx.run_inline_step($task::inline_call(input)).await;
                Ok(ended?)
            }
        }
    };
}

fn spec<D: Task>(execution: Execution) -> TaskSpec<D> {
    TaskSpec::new(execution, Duration::from_secs(5)).retry(Retry::none())
}

inline_step_of!(
    Plain,
    PlainFlow,
    "body_checks_plain",
    "body_checks_plain_flow",
    spec(Execution::Shared)
);
inline_step_of!(
    Isolated,
    IsolatedFlow,
    "body_checks_isolated",
    "body_checks_isolated_flow",
    spec(Execution::Isolated)
);
inline_step_of!(
    Limited,
    LimitedFlow,
    "body_checks_limited",
    "body_checks_limited_flow",
    spec(Execution::Shared).run_limit(ONE_OPEN)
);
inline_step_of!(
    Publishing,
    PublishingFlow,
    "body_checks_publishing",
    "body_checks_publishing_flow",
    spec(Execution::Shared).publish(PROGRESS)
);

/// The codes of the problems that the check of `definitions` finds.
fn problem_codes(definitions: &Definitions) -> Vec<String> {
    match perennial::check(definitions) {
        Ok(_passed) => Vec::new(),
        Err(invalid) => invalid
            .problems
            .iter()
            .map(|problem| format!("{:?}", problem.code))
            .collect(),
    }
}

#[test]
fn an_inline_step_of_a_plain_shared_task_passes() {
    let definitions = Definitions::new()
        .task::<Plain>()
        .durable_function::<PlainFlow>();
    assert_eq!(problem_codes(&definitions), Vec::<String>::new());
}

#[test]
fn an_inline_step_of_a_task_that_an_inline_step_cannot_run_is_a_problem() {
    let found = [
        problem_codes(
            &Definitions::new()
                .task::<Isolated>()
                .durable_function::<IsolatedFlow>(),
        ),
        problem_codes(
            &Definitions::new()
                .task::<Limited>()
                .durable_function::<LimitedFlow>(),
        ),
        problem_codes(
            &Definitions::new()
                .task::<Publishing>()
                .durable_function::<PublishingFlow>(),
        ),
    ];
    assert_eq!(
        found,
        [
            vec!["InlineStepIsolationRefused".to_owned()],
            vec!["InlineStepOfLimitedTask".to_owned()],
            vec!["InlineStepTaskPublishesValue".to_owned()],
        ]
    );
}

/// Modules of the program with the names of database crates.
mod own_modules {
    pub mod postgres {
        pub fn format_id(id: &str) -> String {
            format!("id-{id}")
        }
    }
}

/// A task whose impl has a `for<'a>` before the `for` of the impl.
struct GenericTask<F>(PhantomData<F>);

#[perennial::task]
impl<F: for<'a> Fn(&'a str) -> String + Send + Sync + 'static> Task for GenericTask<F> {
    const NAME: &'static str = "body_checks_generic";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        spec(Execution::Shared)
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// A durable function with such an impl. Its body calls a helper in an own module `postgres`, and writes the calls of its
/// steps with type arguments.
struct GenericFlow<F>(PhantomData<F>);

#[perennial::workflow]
impl<F: for<'a> Fn(&'a str) -> String + Send + Sync + 'static> DurableFunction for GenericFlow<F> {
    const NAME: &'static str = "body_checks_generic_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    // The formatter removes the empty `::<>`.
    #[rustfmt::skip]
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let id = own_modules::postgres::format_id(&input);
        let plain: Result<String, StepError<NoError>> = ctx.run_inline_step(Plain::inline_call::<>(id)).await;
        let generic: Result<String, StepError<NoError>> =
            ctx.run_step(GenericTask::<fn(&str) -> String>::step_call::<>(plain?)).await;
        Ok(generic?)
    }
}

#[test]
fn a_generic_definition_with_calls_that_have_type_arguments_passes() {
    let definitions = Definitions::new()
        .task::<Plain>()
        .task::<GenericTask<fn(&str) -> String>>()
        .durable_function::<GenericFlow<fn(&str) -> String>>();
    assert_eq!(problem_codes(&definitions), Vec::<String>::new());
}

struct Blocking;

#[perennial::task]
impl BlockingTask for Blocking {
    const NAME: &'static str = "body_checks_blocking";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(5)).retry(Retry::none())
    }
    fn run(
        _attempt: perennial::blocking::Attempt,
        input: String,
    ) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

struct BlockingFlow;

#[perennial::workflow]
impl DurableFunction for BlockingFlow {
    const NAME: &'static str = "body_checks_blocking_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let ended: Result<String, StepError<NoError>> =
            ctx.run_inline_step(Blocking::inline_call(input)).await;
        Ok(ended?)
    }
}

#[test]
fn an_inline_step_of_a_blocking_task_in_an_async_body_is_a_problem() {
    let definitions = Definitions::new()
        .blocking_task::<Blocking>()
        .durable_function::<BlockingFlow>();
    assert_eq!(problem_codes(&definitions), ["InlineStepIsolationRefused"]);
}

#[tokio::test]
async fn a_test_runtime_refuses_the_inline_step_that_the_check_refuses() {
    let ran: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Limited>()
            .durable_function::<LimitedFlow>(),
        TestSettings::new("postgresql://postgres@127.0.0.1:1/no_server_listens_here"),
        async |_runtime| Ok(()),
    )
    .await;
    match ran {
        Err(TestRuntimeReason::InvalidConfig(invalid)) => {
            let codes: Vec<String> = invalid
                .problems
                .iter()
                .map(|problem| format!("{:?}", problem.code))
                .collect();
            assert_eq!(codes, ["InlineStepOfLimitedTask"]);
        }
        other => panic!("the test runtime refuses the definitions: {other:?}"),
    }
}

const LISTED: Patch = Patch::new("body_checks_listed");
const NOT_LISTED: Patch = Patch::new("body_checks_not_listed");

struct ReadsPatches;

#[perennial::workflow]
impl DurableFunction for ReadsPatches {
    const NAME: &'static str = "body_checks_reads_patches";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline).patch(LISTED)
    }
    async fn run(ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        let listed = ctx.patch_applies(LISTED).await;
        let not_listed = ctx.patch_applies(NOT_LISTED).await;
        Ok(format!("{input} {listed} {not_listed}"))
    }
}

#[test]
fn a_patch_that_the_spec_does_not_list_is_a_problem_that_names_the_patch() {
    let definitions = Definitions::new().durable_function::<ReadsPatches>();
    let details: Vec<(String, bool)> = match perennial::check(&definitions) {
        Ok(_passed) => Vec::new(),
        Err(invalid) => invalid
            .problems
            .iter()
            .map(|problem| {
                (
                    format!("{:?}", problem.code),
                    problem.detail.contains("`body_checks_not_listed`"),
                )
            })
            .collect(),
    };
    assert_eq!(details, [("PatchNotDeclared".to_owned(), true)]);
}
