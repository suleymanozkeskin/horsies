//! End-to-end tests of a call in the caller's transaction whose future the caller drops before it ends (a timeout, a
//! `select!`): what the commit of the caller stores is a whole run or nothing. A run that is stored runs.
//!
//! Each test makes its own database on the server of `PERENNIAL_TEST_DATABASE_URL`
//! (`perennial_test_support::database::TestDatabase`, named with the prefix of `PERENNIAL_TEST_DATABASE_PREFIX`) and drops
//! it at the end.
#![cfg(feature = "tokio-postgres")]

use std::sync::Arc;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, CallerConnection, CallerStatementError, CallerTransaction, CancelScope,
    CommandOutcome, Definitions, DurableFunction, DurableFunctionSpec, Execution, NoError, Retry,
    RunDeadline, RunStop, RunningSteps, SendOutcome, StartOutcome, Task, TaskSpec, TestRuntime,
    TestSettings, WorkflowContext, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use tokio::sync::Notify;

struct Echo;

#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "dropped_call_echo";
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

struct Flow;

#[perennial::workflow]
impl DurableFunction for Flow {
    const NAME: &'static str = "dropped_call_flow";
    const VERSION: u16 = 1;
    type Input = String;
    type Output = String;
    type Error = NoError;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }
    async fn run(_ctx: WorkflowContext, input: String) -> Result<String, RunStop<NoError>> {
        Ok(input)
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<Echo>().durable_function::<Flow>()
}

/// The caller's connection, which stops answering after its first write: the next statement waits with no end.
struct SilentAfterFirstWrite<'t, 'c> {
    transaction: &'t mut tokio_postgres::Transaction<'c>,
    writes: u32,
    /// Notified when a statement waits.
    waits: Arc<Notify>,
}

impl SilentAfterFirstWrite<'_, '_> {
    async fn answer_only_before_the_first_write(&self) {
        if self.writes > 0 {
            self.waits.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

impl CallerConnection for SilentAfterFirstWrite<'_, '_> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        self.answer_only_before_the_first_write().await;
        self.writes += 1;
        CallerConnection::execute(&mut *self.transaction, statement, params).await
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        self.answer_only_before_the_first_write().await;
        CallerConnection::query(&mut *self.transaction, statement, params).await
    }
}

/// Makes `call` in a transaction of the caller, drops it at the statement that follows its first write, commits the
/// transaction, and lets the engine do the work that is due. `call` gives the text of its answer: a call that answers was
/// not dropped, so the test proves nothing and fails with that answer.
async fn dropped_then_committed(
    runtime: &TestRuntime,
    session: &mut tokio_postgres::Client,
    call: impl AsyncFnOnce(&mut CallerTransaction<'_, SilentAfterFirstWrite<'_, '_>>) -> String,
) {
    let mut transaction = session.transaction().await.expect("begin");
    let waits = Arc::new(Notify::new());
    {
        let mut connection = SilentAfterFirstWrite {
            transaction: &mut transaction,
            writes: 0,
            waits: Arc::clone(&waits),
        };
        let mut caller = runtime.app().transaction(&mut connection);
        tokio::select! {
            answer = call(&mut caller) => panic!("no statement followed the first write of the call: {answer}"),
            () = waits.notified() => {}
        }
    }
    transaction.commit().await.expect("the caller commits");
    let _steps = runtime
        .run_until_idle(50)
        .await
        .expect("the engine is idle");
}

/// The runs of a database that never run: a task run with no queue entry and no end, an open workflow run with no
/// wake-up.
async fn runs_that_never_run(session: &tokio_postgres::Client) -> (i64, i64) {
    let counts = session
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_runs t \
                     WHERE NOT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue q WHERE q.task_run_id = t.id) \
                       AND NOT EXISTS (SELECT 1 FROM perennial.perennial_task_run_ends e WHERE e.task_run_id = t.id)), \
                    (SELECT count(*) FROM perennial.perennial_workflow_runs w \
                     WHERE w.ended_at IS NULL \
                       AND NOT EXISTS (SELECT 1 FROM perennial.perennial_wake_up_queue q WHERE q.workflow_run_id = w.id))",
            &[],
        )
        .await
        .expect("the counts");
    (counts.get(0), counts.get(1))
}

/// Fails unless the cancel was applied.
#[track_caller]
fn cancelled<N: std::fmt::Debug>(outcome: CommandOutcome<N>) {
    match outcome {
        CommandOutcome::Applied { .. } => {}
        other => panic!("the source is cancelled: {other:?}"),
    }
}

/// Runs `test` in a test runtime of a database of its own, then checks that every stored run runs.
async fn every_stored_run_runs(test: impl AsyncFnOnce(&TestRuntime, &mut tokio_postgres::Client)) {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        definitions(),
        TestSettings::new(database.url().to_owned()),
        async |runtime| {
            let mut session = database.connect().await;
            test(runtime, &mut session).await;
            assert_eq!(
                runs_that_never_run(&session).await,
                (0, 0),
                "task runs and workflow runs that are stored and never run"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime opens and closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_that_the_caller_drops_is_stored_whole_or_not_at_all() {
    every_stored_run_runs(async |runtime, session| {
        dropped_then_committed(runtime, session, async |caller| {
            format!(
                "{:?}",
                caller.now().send(Echo::call("dropped".to_owned())).await
            )
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_that_the_caller_drops_is_stored_whole_or_not_at_all() {
    every_stored_run_runs(async |runtime, session| {
        dropped_then_committed(runtime, session, async |caller| {
            let calls = vec![
                Echo::call("first".to_owned()),
                Echo::call("second".to_owned()),
            ];
            format!("{:?}", caller.now().send_batch(calls).await)
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_task_run_that_the_caller_drops_is_stored_whole_or_not_at_all() {
    every_stored_run_runs(async |runtime, session| {
        let source = match runtime.app().send(Echo::call("source".to_owned())).await {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the source is sent: {other:?}"),
        };
        // A rerun takes a source that failed or was cancelled, not one that completed.
        cancelled(
            runtime
                .app()
                .cancel(&source, CancelScope::StopIfRunning, "a source to rerun")
                .await,
        );
        let _steps = runtime.run_until_idle(50).await.expect("the source ends");
        dropped_then_committed(runtime, session, async |caller| {
            format!("{:?}", caller.now().rerun(&source, "once more").await)
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rerun_of_a_workflow_run_that_the_caller_drops_is_stored_whole_or_not_at_all() {
    every_stored_run_runs(async |runtime, session| {
        let source = match runtime.app().start(Flow::call("source".to_owned())).await {
            StartOutcome::Started(started) => started.run,
            other => panic!("the source is started: {other:?}"),
        };
        cancelled(
            runtime
                .app()
                .cancel(&source, RunningSteps::StopRunningSteps, "a source to rerun")
                .await,
        );
        let _steps = runtime.run_until_idle(50).await.expect("the source ends");
        dropped_then_committed(runtime, session, async |caller| {
            format!("{:?}", caller.now().rerun(&source, "once more").await)
        })
        .await;
    })
    .await;
}
