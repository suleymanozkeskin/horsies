//! One E2E worker test harness: a fresh PostgreSQL database, a v0.9 producer
//! [`Client`], a marker directory, and spawned worker/scheduler processes of
//! `perennial-test-worker` (running `Client::serve()` + core child processes).

use std::path::{Path, PathBuf};
use std::time::Duration;

use std::fmt::Debug;

use perennial::PerennialError;

use perennial::{
    BatchSendOutcome, BatchSent, BlockingTask, Client, CommandOutcome, EndJoinNotMet,
    KeyedSendOutcome, KeyedStartOutcome, NoError, NotCompleted, PageRequest, Rerun, RerunOutcome,
    RunRef, ScheduleFireOutcome, SendOutcome, Sent, SignalOutcome, Signaled, StartOutcome, Started,
    StepStateCode, Task, TaskCall, TaskRunOpenCode, TaskRunRef, TaskRunState, Value, WaitAnswer,
    WaitError, WorkflowRef,
    sets::{
        GraphRunEndReason, TaskRunEndCancel, TaskRunEndDeadline, TaskRunEndFailure,
        TaskRunEndReason,
    },
};
use perennial_test_support::database::{TestDatabase, Topology};
use perennial_test_support::poll;
use perennial_test_support::process::TestProcess;

use crate::instance::{Connection, INSTANCE_ENV, Instance, Profile, ReadyClass};
use crate::markers::{MARKER_DIR_ENV, MarkerDir};
use crate::tasks::{basic, classes, custom, recovery};

/// Longest wait for a spawned worker to install schema, start children, and
/// complete its readiness probe task.
pub const READY_LIMIT: Duration = Duration::from_secs(60);

/// How long a worker must stay up after the readiness probe: a refused configuration exits within this time.
const WORKER_ALIVE_CHECK: Duration = Duration::from_millis(1_000);

/// Wait slice for one readiness probe poll.
const READY_PROBE: Duration = Duration::from_millis(500);

/// Longest wait for a scheduler to write its first schedule state row.
pub const SCHEDULER_READY_LIMIT: Duration = Duration::from_secs(30);

/// Resources of one E2E test. Dropped in field order: client, markers, database.
pub struct Suite {
    instance: Instance,
    binary: PathBuf,
    connection: Connection,
    pub app: Client,
    pub markers: MarkerDir,
    pub db: TestDatabase,
}

impl Suite {
    /// Creates a fresh database, producer client, and marker directory.
    ///
    /// Note: in v0.9, `Client::serve()` installs the schema automatically on an
    /// empty database when the first worker or scheduler starts.
    pub async fn start(binary: &str, instance: Instance) -> Suite {
        let db = TestDatabase::create().await;
        let connection = match db.topology() {
            Topology::Direct => Connection {
                database_url: db.url().to_owned(),
                session_database_url: None,
            },
            Topology::TransactionPool { pool_url } => Connection {
                database_url: pool_url.clone(),
                session_database_url: Some(db.url().to_owned()),
            },
        };
        let app = crate::build_sender_client(instance, &connection)
            .unwrap_or_else(|error| panic!("build sender client of {}: {error}", instance.name()));
        Suite {
            instance,
            binary: PathBuf::from(binary),
            connection,
            app,
            markers: MarkerDir::create(),
            db,
        }
    }

    pub fn instance(&self) -> Instance {
        self.instance
    }

    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    pub async fn client(&self) -> perennial_test_support::tokio_postgres::Client {
        self.db.connect().await
    }

    pub fn process_env(&self) -> Vec<(&'static str, String)> {
        let mut env = self.connection.env();
        env.push((INSTANCE_ENV, self.instance.name().to_owned()));
        env.push((MARKER_DIR_ENV, self.markers.path().display().to_string()));
        env.push(("RUST_BACKTRACE", "1".to_owned()));
        env
    }

    pub fn spawn(&self, label: &str, args: &[&str]) -> TestProcess {
        TestProcess::spawn(label, Path::new(&self.binary), args, &self.process_env())
    }

    pub fn spawn_worker(&self, profile: Profile) -> TestProcess {
        self.spawn(
            &format!("worker {}", profile.name()),
            &["worker", "--profile", profile.name()],
        )
    }

    /// Spawn a process of the test worker with extra environment pairs.
    pub fn spawn_with_env(
        &self,
        label: &str,
        args: &[&str],
        extra: &[(&str, &str)],
    ) -> TestProcess {
        let mut env: Vec<(&str, String)> = self.process_env();
        for (name, value) in extra {
            env.push((name, (*value).to_owned()));
        }
        TestProcess::spawn(label, Path::new(&self.binary), args, &env)
    }

    /// Start a worker of `profile` and wait until it installs the schema (if needed),
    /// starts its children, and runs a readiness task of its execution class.
    pub async fn worker(&self, profile: Profile) -> TestProcess {
        let mut worker = self.spawn_worker(profile);
        self.wait_ready(&mut worker, profile).await;
        worker
    }

    /// Start a worker of `profile` with extra environment pairs and wait until it is ready.
    pub async fn worker_with_env(&self, profile: Profile, extra: &[(&str, &str)]) -> TestProcess {
        let mut worker = self.spawn_with_env(
            &format!("worker {}", profile.name()),
            &["worker", "--profile", profile.name()],
            extra,
        );
        self.wait_ready(&mut worker, profile).await;
        worker
    }

    pub async fn wait_ready(&self, worker: &mut TestProcess, profile: Profile) {
        let mut sent_run = None;
        worker
            .wait_until(
                READY_LIMIT,
                "worker installs schema and accepts probe",
                async || {
                    let ready_call = match (self.instance, profile.ready_class()) {
                        (Instance::CustomQueues, ReadyClass::Isolated) => {
                            custom::CustomHealthcheck::call(())
                        }
                        (Instance::RecoveryQueues, ReadyClass::Isolated) => {
                            recovery::RecoveryHealthcheck::call(())
                        }
                        (_, ReadyClass::Isolated) => basic::Healthcheck::call(()),
                        (_, ReadyClass::SharedAsync) => classes::SharedHealthcheck::call(()),
                        (_, ReadyClass::SharedThread) => classes::ThreadHealthcheck::call(()),
                    };
                    match ready_call_send(&self.app, ready_call).await {
                        Some(run) => {
                            sent_run = Some(run);
                            true
                        }
                        None => false,
                    }
                },
            )
            .await;
        let run = sent_run.expect("probe sent");
        worker
            .wait_until(
                READY_LIMIT,
                "worker runs its readiness task",
                async || match self.app.wait(&run, READY_PROBE).await {
                    Ok(WaitAnswer::Completed(ref answer)) if answer == "ready" => true,
                    Ok(WaitAnswer::StillOpen(_)) => false,
                    other => panic!("readiness task {} ended unexpectedly: {other:?}", run.id()),
                },
            )
            .await;
        // Another worker of the same database may have served the probe: a worker that refused its own
        // configuration exits at once, so a worker that is still running after the probe is a ready one.
        poll::never_during(
            WORKER_ALIVE_CHECK,
            &format!("{} exited after the probe was served", worker.label()),
            async || worker.exit_status().is_some(),
        )
        .await;
    }

    /// Start a scheduler process and wait until `perennial.perennial_schedule_state` has rows.
    pub async fn scheduler(&self) -> TestProcess {
        let mut scheduler = self.spawn("scheduler", &["scheduler"]);
        let client = self.client().await;
        scheduler
            .wait_until(
                SCHEDULER_READY_LIMIT,
                "scheduler writes its schedule state",
                async || match client
                    .query_one(
                        "SELECT count(*) FROM perennial.perennial_schedule_state",
                        &[],
                    )
                    .await
                {
                    Ok(row) => row.get::<_, i64>(0) > 0,
                    Err(_) => false,
                },
            )
            .await;
        scheduler
    }
}

/// Send the readiness call. `None` when the send did not commit yet (the worker has not installed the schema).
async fn ready_call_send(
    app: &Client,
    call: TaskCall<(), String, NoError>,
) -> Option<TaskRunRef<(), String, NoError>> {
    match app.send(call).await {
        SendOutcome::Sent(sent) => Some(sent.run),
        SendOutcome::NotSent(_) | SendOutcome::MaybeSent(_) => None,
    }
}

/// An expected success: the call or read gives its value, or the test fails with the answer.
pub trait Must {
    type Value;
    fn must(self, what: &str) -> Self::Value;
}

impl<T, E: Debug> Must for Result<T, E> {
    type Value = T;
    fn must(self, what: &str) -> T {
        match self {
            Ok(value) => value,
            Err(error) => panic!("{what}: {error:?}"),
        }
    }
}

impl<T> Must for Option<T> {
    type Value = T;
    fn must(self, what: &str) -> T {
        match self {
            Some(value) => value,
            None => panic!("{what}: no value"),
        }
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for SendOutcome<R, N, M> {
    type Value = Sent<R>;
    fn must(self, what: &str) -> Sent<R> {
        match self {
            SendOutcome::Sent(sent) => sent,
            other => panic!("{what}: {other:?}"),
        }
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for KeyedSendOutcome<R, N, M> {
    type Value = Sent<R>;
    fn must(self, what: &str) -> Sent<R> {
        match self {
            KeyedSendOutcome::Sent(sent) => sent,
            other => panic!("{what}: {other:?}"),
        }
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for StartOutcome<R, N, M> {
    type Value = Started<R>;
    fn must(self, what: &str) -> Started<R> {
        match self {
            StartOutcome::Started(started) => started,
            other => panic!("{what}: {other:?}"),
        }
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for KeyedStartOutcome<R, N, M> {
    type Value = Started<R>;
    fn must(self, what: &str) -> Started<R> {
        match self {
            KeyedStartOutcome::Started(started) => started,
            other => panic!("{what}: {other:?}"),
        }
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for BatchSendOutcome<R, N, M> {
    type Value = BatchSent<R>;
    fn must(self, what: &str) -> BatchSent<R> {
        match self {
            BatchSendOutcome::BatchSent(sent) => sent,
            other => panic!("{what}: {other:?}"),
        }
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for RerunOutcome<R, N, M> {
    type Value = Rerun<R>;
    fn must(self, what: &str) -> Rerun<R> {
        match self {
            RerunOutcome::Rerun(rerun) => rerun,
            other => panic!("{what}: {other:?}"),
        }
    }
}

impl<N: Debug> Must for CommandOutcome<N> {
    type Value = ();
    fn must(self, what: &str) {
        match self {
            CommandOutcome::Applied { .. } => {}
            other => panic!("{what}: {other:?}"),
        }
    }
}

/// Wait for `run` to complete within `limit`. Panics on any other answer.
pub async fn succeeded<R>(app: &Client, run: &R, limit: Duration) -> R::Output
where
    R: RunRef,
    R::Output: Debug,
    R::StateCode: Debug,
    R::Error: Debug,
    R::EndReason: Debug,
{
    match app.wait(run, limit).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("run {} did not complete: {other:?}", run.id()),
    }
}

/// Wait for `run` to end without a value within `limit`: a declared error or a run end. Panics on any other answer.
pub async fn failed<R>(app: &Client, run: &R, limit: Duration) -> WaitError<R::Error, R::EndReason>
where
    R: RunRef,
    R::Output: Debug,
    R::StateCode: Debug,
{
    match app.wait(run, limit).await {
        Err(error) => error,
        Ok(answer) => panic!("run {} did not end without a value: {answer:?}", run.id()),
    }
}

/// The system failure code of a task run that Perennial ended with a failure of its own.
pub fn system_failure<E: Debug>(error: &WaitError<E, TaskRunEndReason>) -> TaskRunEndFailure {
    match error {
        WaitError::NotCompleted(NotCompleted {
            reason: TaskRunEndReason::BuiltInFailure(failure),
            ..
        }) => failure.code,
        other => panic!("expected a system failure, got {other:?}"),
    }
}

/// The deadline code of a task run that ended with its deadline passed.
pub fn deadline_passed<E: Debug>(error: &WaitError<E, TaskRunEndReason>) -> TaskRunEndDeadline {
    match error {
        WaitError::NotCompleted(NotCompleted {
            reason: TaskRunEndReason::DeadlinePassed(passed),
            ..
        }) => passed.code,
        other => panic!("expected a deadline end, got {other:?}"),
    }
}

/// The cancel code of a task run that ended cancelled.
pub fn cancelled<E: Debug>(error: &WaitError<E, TaskRunEndReason>) -> TaskRunEndCancel {
    match error {
        WaitError::NotCompleted(NotCompleted {
            reason: TaskRunEndReason::Cancelled(cancelled),
            ..
        }) => cancelled.code,
        other => panic!("expected a cancelled end, got {other:?}"),
    }
}

/// The declared error of a task run that failed with one.
pub fn declared<E: Debug, N: Debug>(error: WaitError<E, N>) -> E {
    match error {
        WaitError::Failed(declared) => declared,
        other => panic!("expected a declared error, got {other:?}"),
    }
}

impl Must for ScheduleFireOutcome {
    type Value = ();
    fn must(self, what: &str) {
        match self {
            ScheduleFireOutcome::Fired { .. } => {}
            other => panic!("{what}: {other:?}"),
        }
    }
}

/// The end join refusal of a graph run that ended because its end join was not met.
pub fn end_join_not_met<E: Debug>(error: &WaitError<E, GraphRunEndReason>) -> &EndJoinNotMet {
    match error {
        WaitError::NotCompleted(NotCompleted {
            reason: GraphRunEndReason::EndJoinNotMet(not_met),
            ..
        }) => not_met,
        other => panic!("expected EndJoinNotMet, got {other:?}"),
    }
}

impl<R: Debug, N: Debug, M: Debug> Must for SignalOutcome<R, N, M> {
    type Value = Signaled<R>;
    fn must(self, what: &str) -> Signaled<R> {
        match self {
            SignalOutcome::Signaled(signaled) => signaled,
            other => panic!("{what}: {other:?}"),
        }
    }
}

/// Wait until the task run `run` is running, at most `limit`.
pub async fn wait_running<In: Value, T: Value, E: PerennialError>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
    limit: Duration,
) {
    poll::poll_until(limit, "the task run is running", async || {
        match app.state(run).await {
            Ok(state) => match state.state {
                TaskRunState::Open(open) if open.code == TaskRunOpenCode::Running => Some(()),
                TaskRunState::Open(_) | TaskRunState::Ended(_) => None,
            },
            Err(_) => None,
        }
    })
    .await;
}

/// The state of every node of a graph run, by node id.
pub async fn node_states<W: WorkflowRef>(
    app: &Client,
    run: &W,
) -> std::collections::BTreeMap<String, StepStateCode> {
    let page = app
        .steps(run, PageRequest::first(100))
        .await
        .unwrap_or_else(|reason| panic!("read the steps of run {}: {reason:?}", run.id()));
    page.items
        .iter()
        .filter_map(|step| step.node().map(|node| (node.to_owned(), step.state())))
        .collect()
}

/// Wait until the task run `run` is claimed, running or ended, at most `limit`.
pub async fn wait_claimed<In: Value, T: Value, E: PerennialError>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
    limit: Duration,
) {
    poll::poll_until(limit, "the task run is claimed", async || {
        match app.state(run).await {
            Ok(state) => match state.state {
                TaskRunState::Open(open) if open.code == TaskRunOpenCode::Waiting => None,
                TaskRunState::Open(_) | TaskRunState::Ended(_) => Some(()),
            },
            Err(_) => None,
        }
    })
    .await;
}
