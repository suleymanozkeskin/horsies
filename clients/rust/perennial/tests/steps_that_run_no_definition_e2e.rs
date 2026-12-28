//! End-to-end tests of `app.step` on a step that runs no task and no workflow: its value is never given as the output of
//! the definition that the call names.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError,
    Retry, RunDeadline, RunStop, StartOutcome, Task, TaskSpec, TestRuntime, TestSettings,
    WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

struct Charge;

#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "no_definition_charge";
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, cents: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(cents)
    }
}

/// Step 1 records the discount, and step 2 charges the rest.
struct Order;

#[perennial::workflow]
impl DurableFunction for Order {
    const NAME: &'static str = "no_definition_order";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(ctx: WorkflowContext, cents: i64) -> Result<i64, RunStop<NoError>> {
        let discount = ctx
            .record(|| 42_i64)
            .await
            .expect("the number is under the limit of a recorded value");
        Ok(ctx.run_step(Charge::step_call(cents - discount)).await?)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recorded_value_is_not_given_as_the_output_of_a_task() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new()
            .task::<Charge>()
            .durable_function::<Order>(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let run = match runtime.app().start(Order::call(500)).await {
                StartOutcome::Started(started) => started.run,
                other => panic!("the start commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(100)
                .await
                .expect("the engine is idle");
            let charged = runtime
                .app()
                .step(&run, 2_u32, Charge::definition())
                .await
                .expect("step 2 is a step of the task");
            assert!(
                matches!(charged.outcome, Some(Ok(458))),
                "{:?}",
                charged.outcome
            );
            let refused = runtime
                .app()
                .step(&run, 1_u32, Charge::definition())
                .await
                .expect_err("step 1 is a recorded value");
            let refused = format!("{refused:?}");
            assert!(refused.contains("StepOfAnotherDefinition"), "{refused}");
            assert!(refused.contains("RECORDED_VALUE"), "{refused}");
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}
