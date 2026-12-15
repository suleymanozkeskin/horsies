//! One E2E worker test harness: a fresh PostgreSQL database, a v0.9 producer
//! [`Client`], a marker directory, and spawned worker/scheduler processes of
//! `horsies-test-worker` (running `Client::serve()` + core child processes).

use std::path::{Path, PathBuf};
use std::time::Duration;

use horsies::{BlockingTask, Client, HorsiesError, Task, TaskRunRef, TaskWaitError, Value};
use horsies_test_support::database::{TestDatabase, Topology};
use horsies_test_support::process::TestProcess;

use crate::instance::{Connection, Instance, Profile, ReadyClass, INSTANCE_ENV};
use crate::markers::{MarkerDir, MARKER_DIR_ENV};
use crate::tasks::{basic, classes, custom, recovery};

/// Longest wait for a spawned worker to install schema, start children, and
/// complete its readiness probe task.
pub const READY_LIMIT: Duration = Duration::from_secs(60);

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

    pub async fn client(&self) -> horsies_test_support::tokio_postgres::Client {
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

    /// Start a worker of `profile` and wait until it installs the schema (if needed),
    /// starts its children, and runs a readiness task of its execution class.
    pub async fn worker(&self, profile: Profile) -> TestProcess {
        let mut worker = self.spawn_worker(profile);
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
                    match self.app.send(ready_call).await {
                        Ok(sent) => {
                            sent_run = Some(sent.run);
                            true
                        }
                        Err(_) => false,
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
                    Ok(ref s) if s == "ready" => true,
                    Err(TaskWaitError::WaitTimedOut(_)) => false,
                    other => panic!("readiness task {} ended unexpectedly: {other:?}", run.id()),
                },
            )
            .await;
    }

    /// Start a scheduler process and wait until `horsies.horsies_schedule_state` has rows.
    pub async fn scheduler(&self) -> TestProcess {
        let mut scheduler = self.spawn("scheduler", &["scheduler"]);
        let client = self.client().await;
        scheduler
            .wait_until(
                SCHEDULER_READY_LIMIT,
                "scheduler writes its schedule state",
                async || match client
                    .query_one("SELECT count(*) FROM horsies.horsies_schedule_state", &[])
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

/// Wait for `run` to succeed within `limit`. Panics on failure or timeout.
pub async fn succeeded<In, T, E>(app: &Client, run: &TaskRunRef<In, T, E>, limit: Duration) -> T
where
    In: Value,
    T: Value,
    E: HorsiesError + std::fmt::Debug,
{
    match app.wait(run, limit).await {
        Ok(value) => value,
        Err(other) => panic!("task {} did not succeed: {other:?}", run.id()),
    }
}

/// Wait for `run` to fail (declared error or system failure) within `limit`.
pub async fn failed<In, T, E>(
    app: &Client,
    run: &TaskRunRef<In, T, E>,
    limit: Duration,
) -> TaskWaitError<E>
where
    In: Value,
    T: Value + std::fmt::Debug,
    E: HorsiesError,
{
    match app.wait(run, limit).await {
        Err(err) => err,
        Ok(value) => panic!("task {} unexpectedly succeeded with {value:?}", run.id()),
    }
}
