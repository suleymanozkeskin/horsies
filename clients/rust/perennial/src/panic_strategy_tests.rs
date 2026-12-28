//! The panic strategy of the build in the check. A build that aborts is refused with `PANIC_STRATEGY_IS_ABORT` about the
//! program and `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND` about each blocking durable function version; a build that
//! unwinds passes the same definitions. A test build always unwinds, so the tests give the strategy to the crate entries
//! under `perennial::check` and `Client::create`.

use perennial_core::check::{ClientCheckCode, ClientCheckProblem};
use perennial_core::client::CallForm;

use crate::compile::{PanicStrategy, panic_strategy_problems};
use crate::{
    BlockingDurableFunction, BlockingDurableFunctionSpec, CallName, CheckProblemCode,
    CheckSeverity, Client, Config, Database, Definitions, DurableFunction, DurableFunctionSpec,
    Execution, InvalidConfig, NoError, Queue, Retention, RunDeadline, RunStop, WorkflowContext,
};

const QUEUE: Queue = Queue::new("panic_q", 1);

/// The database of the `create` tests. `create` does no I/O, so no test connects to it.
const UNUSED_DATABASE_URL: &str = "postgresql://postgres@127.0.0.1:55433/unused_offline_check";

struct BlockingV1;

#[crate::workflow]
impl BlockingDurableFunction for BlockingV1 {
    const NAME: &'static str = "panic_blocking";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    fn run(_ctx: crate::blocking::WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct BlockingV2;

#[crate::workflow]
impl BlockingDurableFunction for BlockingV2 {
    const NAME: &'static str = "panic_blocking";
    const VERSION: u16 = 2;
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> BlockingDurableFunctionSpec<Self> {
        BlockingDurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    fn run(_ctx: crate::blocking::WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

struct AsyncDurable;

#[crate::workflow]
impl DurableFunction for AsyncDurable {
    const NAME: &'static str = "panic_async";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = ();
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
            .queue(QUEUE)
            .retention(Retention::days(1))
    }

    async fn run(_ctx: WorkflowContext, _input: ()) -> Result<(), RunStop<NoError>> {
        Ok(())
    }
}

/// Two versions of a blocking durable function and one async durable function.
fn blocking_and_async_definitions() -> Definitions {
    Definitions::new()
        .blocking_durable_function::<BlockingV1>()
        .blocking_durable_function::<BlockingV2>()
        .durable_function::<AsyncDurable>()
}

/// The code and the subject text of each client problem, in their order.
fn codes_and_subjects(problems: &[ClientCheckProblem]) -> Vec<(ClientCheckCode, String)> {
    problems
        .iter()
        .map(|problem| (problem.code, problem.subject.rendered()))
        .collect()
}

/// The code, the severity and the subject text of each listed problem, in the order of the check.
fn listed(invalid: &InvalidConfig) -> Vec<(CheckProblemCode, CheckSeverity, String)> {
    invalid
        .problems
        .iter()
        .map(|problem| (problem.code, problem.severity, problem.subject.text.clone()))
        .collect()
}

/// What the check lists for `blocking_and_async_definitions` in a build that aborts: the order of the check is the
/// position of the code in the catalog, then the subject.
fn refusal_of_a_build_that_aborts() -> Vec<(CheckProblemCode, CheckSeverity, String)> {
    vec![
        (
            CheckProblemCode::BlockingDurableBodyNeedsPanicUnwind,
            CheckSeverity::Problem,
            "workflow panic_blocking version 1".to_owned(),
        ),
        (
            CheckProblemCode::BlockingDurableBodyNeedsPanicUnwind,
            CheckSeverity::Problem,
            "workflow panic_blocking version 2".to_owned(),
        ),
        (
            CheckProblemCode::PanicStrategyIsAbort,
            CheckSeverity::Problem,
            "program".to_owned(),
        ),
    ]
}

#[test]
fn a_build_that_unwinds_has_no_panic_strategy_problem() {
    let definitions = blocking_and_async_definitions();
    let problems = panic_strategy_problems(definitions.registry(), PanicStrategy::Unwind);
    assert!(problems.is_empty(), "{problems:?}");
}

#[test]
fn a_build_that_aborts_is_a_problem_of_the_program_and_of_each_blocking_durable_version() {
    let definitions = blocking_and_async_definitions();
    let problems = panic_strategy_problems(definitions.registry(), PanicStrategy::Abort);
    assert_eq!(
        codes_and_subjects(&problems),
        vec![
            (ClientCheckCode::PanicStrategyIsAbort, "program".to_owned()),
            (
                ClientCheckCode::BlockingDurableBodyNeedsPanicUnwind,
                "workflow panic_blocking version 1".to_owned(),
            ),
            (
                ClientCheckCode::BlockingDurableBodyNeedsPanicUnwind,
                "workflow panic_blocking version 2".to_owned(),
            ),
        ],
    );
}

#[test]
fn a_build_that_aborts_with_no_blocking_durable_function_is_one_problem_of_the_program() {
    let definitions = Definitions::new().durable_function::<AsyncDurable>();
    let problems = panic_strategy_problems(definitions.registry(), PanicStrategy::Abort);
    assert_eq!(
        codes_and_subjects(&problems),
        vec![(ClientCheckCode::PanicStrategyIsAbort, "program".to_owned())],
    );
}

/// The entry under `perennial::check`: only the strategy differs between the two calls.
#[test]
fn check_refuses_a_build_that_aborts_and_passes_the_same_definitions_in_a_build_that_unwinds() {
    let definitions = blocking_and_async_definitions();
    let invalid =
        crate::checks::check_definitions_only(definitions.registry(), PanicStrategy::Abort)
            .expect_err("the check refuses a build that aborts");
    assert_eq!(invalid.subject.call, CallName::Check);
    assert_eq!(listed(&invalid), refusal_of_a_build_that_aborts());
    let passed =
        crate::checks::check_definitions_only(definitions.registry(), PanicStrategy::Unwind)
            .expect("the same definitions pass in a build that unwinds");
    assert!(passed.findings.is_empty(), "{:?}", passed.findings);
}

/// The entry under `Client::create`: only the strategy differs between the two calls.
#[test]
fn create_refuses_a_build_that_aborts_and_creates_the_client_of_a_build_that_unwinds() {
    let config = Config::new(Database::new(UNUSED_DATABASE_URL));
    let invalid = Client::create_in_form(
        blocking_and_async_definitions(),
        &config,
        CallForm::Async,
        PanicStrategy::Abort,
    )
    .expect_err("create refuses a build that aborts");
    assert_eq!(invalid.subject.call, CallName::Create);
    assert_eq!(listed(&invalid), refusal_of_a_build_that_aborts());
    let _client = Client::create_in_form(
        blocking_and_async_definitions(),
        &config,
        CallForm::Async,
        PanicStrategy::Unwind,
    )
    .expect("create makes the client of a build that unwinds");
}

/// Cargo builds a test with unwind whatever the profile sets, so the public entries of a test read `Unwind`.
#[test]
fn a_test_build_unwinds_and_its_public_check_passes_a_blocking_durable_function() {
    assert_eq!(PanicStrategy::of_this_build(), PanicStrategy::Unwind);
    let passed = crate::check(&blocking_and_async_definitions()).expect("the check passes");
    assert!(passed.findings.is_empty(), "{:?}", passed.findings);
}
