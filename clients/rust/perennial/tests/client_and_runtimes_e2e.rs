//! End-to-end tests of one client that several tokio runtimes use: a call whose runtime ends, or stands still, while
//! the client connects does not keep the later calls of the client from connecting. A test runtime runs its bodies also
//! in a `LocalSet`.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.

use std::task::Poll;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, Execution, NoError, Retry,
    SendOutcome, Task, TaskSpec, TestRuntime, TestSettings, WaitAnswer, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "runtimes_echo";
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30)).retry(Retry::none())
    }
    async fn run(_attempt: Attempt, input: String) -> Result<String, AttemptStop<NoError>> {
        Ok(input)
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<Echo>()
}

fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

/// What the runtime of the first call does after the first poll of the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstRuntime {
    /// The runtime is dropped.
    Ends,
    /// The runtime stays, and nothing drives it.
    StandsStill,
}

/// The answer of a send on a second runtime, after a first call began to connect on a runtime that `first` describes.
fn send_after_a_first_call(url: &str, first: FirstRuntime) -> String {
    let client = Client::create(definitions(), Config::new(Database::new(url))).expect("a client");
    let first_runtime = current_thread_runtime();
    first_runtime.block_on(async {
        let mut call = Box::pin(client.send(Echo::call("first".to_owned())));
        let answered =
            std::future::poll_fn(|context| Poll::Ready(call.as_mut().poll(context).is_ready()))
                .await;
        assert!(!answered, "the first call waits for the connect");
    });
    let kept = match first {
        FirstRuntime::Ends => {
            drop(first_runtime);
            None
        }
        FirstRuntime::StandsStill => Some(first_runtime),
    };
    let second_runtime = current_thread_runtime();
    let answer = second_runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(20),
            client.send(Echo::call("second".to_owned())),
        )
        .await
    });
    drop(kept);
    match answer {
        Ok(SendOutcome::Sent(_sent)) => "sent".to_owned(),
        Ok(other) => format!("{other:?}"),
        Err(_elapsed) => "no answer within 20 s".to_owned(),
    }
}

async fn second_call_after(first: FirstRuntime) -> String {
    let database = TestDatabase::create().await;
    let scope: Result<String, TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |_runtime| {
            let url = database.url().to_owned();
            Ok(
                std::thread::spawn(move || send_after_a_first_call(&url, first))
                    .join()
                    .unwrap_or_else(|panic| {
                        match panic.downcast_ref::<perennial::PerennialDefect>() {
                            Some(defect) => format!("a defect: {defect}"),
                            None => "a panic".to_owned(),
                        }
                    }),
            )
        },
    )
    .await;
    scope.expect("the test runtime opens and closes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_connects_after_the_runtime_of_its_first_call_ended() {
    assert_eq!(second_call_after(FirstRuntime::Ends).await, "sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_connects_while_the_runtime_of_its_first_call_stands_still() {
    assert_eq!(second_call_after(FirstRuntime::StandsStill).await, "sent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_of_a_test_runtime_in_a_local_set_completes() {
    let database = TestDatabase::create().await;
    let scope = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime: &TestRuntime| {
            let run = match runtime.app().send(Echo::call("local".to_owned())).await {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("the send commits: {other:?}"),
            };
            let _steps = runtime
                .run_until_idle(50)
                .await
                .expect("the engine is idle");
            match runtime.app().wait(&run, Duration::ZERO).await {
                Ok(WaitAnswer::Completed(output)) => Ok::<String, TestRuntimeReason>(output),
                other => panic!("the run completes: {other:?}"),
            }
        },
    );
    let output = tokio::task::LocalSet::new().run_until(scope).await;
    assert_eq!(output.expect("the test runtime opens and closes"), "local");
}
