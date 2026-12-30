//! How long a due task waits for a permit of the cluster, or of its queue, that an attempt of
//! another route gives back, on real workers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use super::loss_tests::{send_attempts_when_open, until_begun};
use super::serve_tests::{assert_stopped_clean, send_owed_notices, RunningWorker};
use super::test_child::lingering_wait_bodies::{SIGNAL_WAIT_FLOW, WAITED_SIGNAL};
use super::test_child::loss_bodies::BLOCKING_TASK;
use super::test_child::{core_test_child_command, PAUSE_TASK};
use super::tests::{ended_run, registered_class, BOOT_WAIT, POLL};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children, Workflow};
use super::wake_up_tests::start_when_open;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{
    ClusterCapDeclaration, SignalDeclaration, TaskPlacement, WorkflowForm,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// The holder of the one permit is on the async route, the task that waits on the thread route.
const TASKS: [(&str, ExecutionMode); 2] = [
    (PAUSE_TASK, ExecutionMode::SharedAsync),
    (BLOCKING_TASK, ExecutionMode::SharedThread),
];
const ASYNC_ONLY: Children = Children {
    isolated: 0,
    shared_async: 1,
    shared_thread: 0,
};
const THREAD_ONLY: Children = Children {
    isolated: 0,
    shared_async: 0,
    shared_thread: 1,
};
const BOTH: Children = Children {
    isolated: 0,
    shared_async: 1,
    shared_thread: 1,
};
const HOLD_MILLIS: i64 = 1_300;
const ROUNDS: u32 = 10;
/// A round ends at a poll. Each round starts this much later after it than the round before, so
/// the permit comes back at another time between two polls.
const SHIFT: Duration = Duration::from_millis(430);
/// Far above a claim at a doorbell, far below the poll.
const AT_THE_DOORBELL_MILLIS: i64 = 500;

/// Long enough for the claim at the doorbell, which passes over the locked row.
const ROW_HELD: Duration = Duration::from_millis(200);

/// What has one permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Capped {
    Cluster,
    /// The one queue of both routes.
    Queue,
}

const QUEUE: &str = "capped";

impl Capped {
    fn write(self, claim: &mut Value) {
        let one = json!({"kind": "TASKS", "tasks": 1});
        match self {
            Self::Cluster => claim["cluster_wide_cap"] = one,
            Self::Queue => {
                claim["queues"] = json!({
                    "kind": "CUSTOM",
                    "queues": [{"name": QUEUE, "priority": 1, "max_concurrency": one}],
                });
            }
        }
    }

    fn definitions(self) -> AppDefinitions {
        let waits_for_a_signal = Workflow {
            name: SIGNAL_WAIT_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::SharedAsync,
            steps: Vec::new(),
        };
        let mut definitions = app_definitions(&TASKS, vec![waits_for_a_signal]);
        for workflow in &mut definitions.workflows {
            workflow.signals = vec![SignalDeclaration {
                name: WAITED_SIGNAL.to_owned(),
                buffer_limit: 1,
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            }];
        }
        for version in &mut definitions.workflow_versions {
            version.signals = vec![WAITED_SIGNAL.to_owned()];
            if self == Self::Queue {
                version.wake_up_queue = QUEUE.to_owned();
            }
        }
        if self == Self::Cluster {
            definitions.cluster_settings.cluster_cap = Some(ClusterCapDeclaration {
                limit: 1,
                stripes: None,
            });
        } else {
            for task in &mut definitions.tasks {
                let TaskPlacement::Queued { queue_name, .. } = &mut task.placement else {
                    panic!("the tasks of the test app are queued");
                };
                *queue_name = QUEUE.to_owned();
            }
        }
        definitions
    }
}

/// Workers of one app that may run one attempt at a time.
struct OnePermit {
    database: TestDatabase,
    _pids: TestDir,
    workers: Vec<RunningWorker>,
    pool: CorePool,
    class: i16,
}

impl OnePermit {
    async fn serve(capped: Capped, kinds: &[Children]) -> Self {
        let database = TestDatabase::create_empty().await;
        let pids = TestDir::new();
        let command = core_test_child_command(pids.path());
        let mut workers = Vec::with_capacity(kinds.len());
        for children in kinds {
            let mut document = manifest_document_of(database.url(), &command, children, &TASKS);
            capped.write(&mut document["claim"]);
            workers.push(RunningWorker::start(
                parsed(&document),
                capped.definitions(),
            ));
            let _class = registered_class(&database).await;
        }
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        let served = Self {
            database,
            _pids: pids,
            workers,
            pool,
            class,
        };
        // both routes are served before the first round
        for (task, input) in [(PAUSE_TASK, r#"{"micros":1000}"#), (BLOCKING_TASK, "{}")] {
            let run = served.send(task, input).await;
            served.completed(run).await;
        }
        served
    }

    async fn send(&self, task: &str, input: &str) -> Uuid {
        let run = send_attempts_when_open(&self.pool, task, self.class, input.as_bytes(), 1).await;
        send_owed_notices(&self.database).await;
        run
    }

    async fn completed(&self, run: Uuid) {
        let record = ended_run(&self.pool, run).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
    }

    /// The time from the end of the holder of the permit to the claim of the task that waits
    /// for it, in milliseconds on the clock of the database. Both times are those of the start of
    /// a transaction, so a claim at once can be a few milliseconds before the end.
    async fn wait_for_the_permit(&self) -> i64 {
        let input = json!({ "micros": HOLD_MILLIS * 1_000 }).to_string();
        let holder = self.send(PAUSE_TASK, &input).await;
        until_begun(&self.database, holder).await;
        let waiting = self.send(BLOCKING_TASK, "{}").await;
        self.completed(holder).await;
        self.completed(waiting).await;
        let (freed, claimed): (DateTime<Utc>, DateTime<Utc>) = self
            .database
            .client()
            .query_one(
                "SELECT h.ended_at, w.claimed_at FROM perennial.perennial_task_run_ends h, \
                 perennial.perennial_task_run_ends w WHERE h.task_run_id = $1 AND w.task_run_id = $2",
                &[&holder, &waiting],
            )
            .await
            .map(|row| (row.get(0), row.get(1)))
            .expect("read both ends");
        let wait = (claimed - freed).num_milliseconds();
        assert!(
            wait > -HOLD_MILLIS / 2,
            "the claim did not wait for the permit: {wait} ms"
        );
        wait
    }

    /// The time from the end of a wake-up that held the permit to the claim of the task that
    /// waits for it. The wake-up waits for a signal: it lingers with its permit, then suspends.
    async fn wait_for_the_permit_of_a_wake_up(&self) -> i64 {
        let class: i16 = self
            .database
            .client()
            .query_one(
                "SELECT retention_class_id FROM perennial.perennial_retention_classes WHERE family = 2",
                &[],
            )
            .await
            .expect("the class of the workflows")
            .get(0);
        let run = start_when_open(&self.pool, SIGNAL_WAIT_FLOW, class, b"{}").await;
        send_owed_notices(&self.database).await;
        self.until_the_wake_up_holds_the_permit(run).await;
        let waiting = self.send(BLOCKING_TASK, "{}").await;
        self.completed(waiting).await;
        let (freed, claimed): (DateTime<Utc>, DateTime<Utc>) = self
            .database
            .client()
            .query_one(
                "SELECT (SELECT ended_at FROM perennial.perennial_workflow_run_wake_ups \
                         WHERE workflow_run_id = $1 ORDER BY ended_at LIMIT 1), \
                        (SELECT claimed_at FROM perennial.perennial_task_run_ends \
                         WHERE task_run_id = $2)",
                &[&run, &waiting],
            )
            .await
            .map(|row| (row.get(0), row.get(1)))
            .expect("read the end of the wake-up and the claim");
        (claimed - freed).num_milliseconds()
    }

    async fn until_the_wake_up_holds_the_permit(&self, run: Uuid) {
        let held = tokio::time::timeout(BOOT_WAIT, async {
            loop {
                let row = self
                    .database
                    .client()
                    .query_opt(
                        "SELECT 1 FROM perennial.perennial_wake_up_queue \
                         WHERE workflow_run_id = $1 AND queue_stripe IS NOT NULL",
                        &[&run],
                    )
                    .await
                    .expect("read the wake-up");
                if row.is_some() {
                    break;
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await;
        held.expect("the wake-up is claimed with the permit");
    }

    /// The time from the moment at which another session lets go of the row of the only permit,
    /// which is free, to the claim of a task that was sent while the row was held.
    async fn wait_for_the_row_of_the_permit(&self) -> i64 {
        let mut client = perennial_core_store::test_support::connect(self.database.url()).await;
        let holder = client.transaction().await.expect("begin");
        let free: i32 = holder
            .query_one(
                "SELECT free FROM perennial.perennial_queue_permit_stripes FOR UPDATE",
                &[],
            )
            .await
            .expect("lock the row of the permit")
            .get(0);
        assert_eq!(free, 1, "the permit is free");
        let waiting = self.send(BLOCKING_TASK, "{}").await;
        tokio::time::sleep(ROW_HELD).await;
        let let_go: DateTime<Utc> = holder
            .query_one("SELECT clock_timestamp()", &[])
            .await
            .expect("the clock")
            .get(0);
        holder.rollback().await.expect("let go");
        self.completed(waiting).await;
        let claimed: DateTime<Utc> = self
            .database
            .client()
            .query_one(
                "SELECT claimed_at FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
                &[&waiting],
            )
            .await
            .expect("read the claim")
            .get(0);
        (claimed - let_go).num_milliseconds()
    }

    async fn waits(&self, workers: &str) -> Vec<i64> {
        let mut waits = Vec::new();
        for round in 0..ROUNDS {
            tokio::time::sleep(SHIFT * round).await;
            waits.push(self.wait_for_the_permit().await);
        }
        eprintln!("WAITS for a permit in ms, {workers}: {waits:?}");
        waits
    }

    async fn stop(self) {
        self.pool.close();
        for worker in self.workers {
            assert_stopped_clean(&worker.stop().await);
        }
        self.database.drop().await;
    }
}

/// The control: the worker that ends the attempt also serves the route of the task that waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_of_the_same_worker_is_claimed_as_soon_as_the_permit_is_free() {
    let served = OnePermit::serve(Capped::Cluster, &[BOTH]).await;
    let waits = served.waits("cluster, one worker of both routes").await;
    served.stop().await;
    assert!(
        waits.iter().all(|wait| *wait < AT_THE_DOORBELL_MILLIS),
        "{waits:?}"
    );
}

/// The end of an attempt tells the workers of its queue, or every worker for a permit of the
/// cluster, also those that do not serve its route.
async fn the_notice_finds_the_permit_of(capped: Capped) {
    let served = OnePermit::serve(capped, &[ASYNC_ONLY, THREAD_ONLY]).await;
    let waits = served
        .waits(&format!("{capped:?}, a worker for each route"))
        .await;
    served.stop().await;
    assert!(
        waits.iter().all(|wait| *wait < AT_THE_DOORBELL_MILLIS),
        "{waits:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_of_another_worker_is_claimed_as_soon_as_a_permit_of_the_cluster_is_free() {
    the_notice_finds_the_permit_of(Capped::Cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_of_another_worker_is_claimed_as_soon_as_a_permit_of_its_queue_is_free() {
    the_notice_finds_the_permit_of(Capped::Queue).await;
}

/// A wake-up holds a permit of its wake-up queue. Its return tells the workers of that queue, as
/// the return of an attempt does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_is_claimed_as_soon_as_a_wake_up_gives_back_the_permit_of_the_queue() {
    let served = OnePermit::serve(Capped::Queue, &[ASYNC_ONLY, THREAD_ONLY]).await;
    let mut waits = Vec::new();
    for round in 0..4 {
        tokio::time::sleep(SHIFT * round).await;
        waits.push(served.wait_for_the_permit_of_a_wake_up().await);
    }
    eprintln!("WAITS for a permit of a wake-up in ms: {waits:?}");
    served.stop().await;
    assert!(
        waits.iter().all(|wait| *wait < AT_THE_DOORBELL_MILLIS),
        "{waits:?}"
    );
}

/// A claim passes over a permit row that another session has locked. The permit is free, so the
/// task does not wait for the poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_is_claimed_soon_after_the_row_of_the_only_free_permit_is_let_go() {
    let served = OnePermit::serve(Capped::Queue, &[BOTH]).await;
    let mut waits = Vec::new();
    for round in 0..4 {
        tokio::time::sleep(SHIFT * round).await;
        waits.push(served.wait_for_the_row_of_the_permit().await);
    }
    eprintln!("WAITS for the row of a free permit in ms: {waits:?}");
    served.stop().await;
    assert!(
        waits.iter().all(|wait| *wait < AT_THE_DOORBELL_MILLIS),
        "{waits:?}"
    );
}
