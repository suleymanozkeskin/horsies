//! `wait_reply` for a signal whose receiving run is not in the database: the answer is the reason of an absent run.

use std::time::Duration;

use perennial::{
    CallName, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError, Reason,
    ReplyWaitAnswer, RunStop, Signal, SignalOutcome, StartOutcome, TestRuntime, TestSettings,
    WorkflowContext,
    sets::{ReplyWaitReason, TestRuntimeReason},
};
use perennial_test_support::database::TestDatabase;

const QUESTION: Signal<i64, String> = Signal::new("roar_question", 1);

struct Receiver;

#[perennial::workflow]
impl DurableFunction for Receiver {
    const NAME: &'static str = "roar_receiver";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, Duration::from_secs(300)).signal(QUESTION)
    }
    async fn run(_ctx: WorkflowContext, input: i64) -> Result<i64, RunStop<NoError>> {
        Ok(input)
    }
}

async fn on_runtime(body: impl AsyncFnOnce(&TestRuntime)) {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().durable_function::<Receiver>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            body(rt).await;
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wait_for_the_reply_of_a_run_of_another_database_says_that_the_run_is_not_found() {
    on_runtime(async |rt| {
        on_runtime(async |other| {
            let run = match rt.app().start(Receiver::call(1)).await {
                StartOutcome::Started(started) => started.run,
                refused => panic!("the start: {refused:?}"),
            };
            let signaled = match rt.app().signal(&run, QUESTION.with(1)).await {
                SignalOutcome::Signaled(signaled) => signaled,
                refused => panic!("the signal: {refused:?}"),
            };
            let present = rt.app().wait_reply(&signaled, Duration::ZERO).await;
            assert!(
                matches!(present, Ok(ReplyWaitAnswer::StillOpen(_))),
                "{present:?}"
            );
            // The id range of the run is still open in the other database, so a run with this id could still commit there.
            match other.app().wait_reply(&signaled, Duration::ZERO).await {
                Err(ReplyWaitReason::RunNotFoundMayStillCommit(absent)) => {
                    assert_eq!(absent.subject().call, CallName::WaitReply);
                }
                answered => panic!("the reply of an absent run: {answered:?}"),
            }
        })
        .await;
    })
    .await;
}
