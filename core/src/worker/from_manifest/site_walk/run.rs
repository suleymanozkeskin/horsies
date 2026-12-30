//! One run of a scenario: a database, a worker and children of its own, the
//! work, and the rules that hold after it.

use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::SemaphorePermit;
use tokio::time::Instant;
use uuid::Uuid;

use super::scenarios::{Flow, Scenario};
use super::sites::Order;
use super::warm_up::end_of_warm_up;
use super::{END_BOUND, WORKER_PLACES};
use crate::worker::from_manifest::loss_tests::send_attempts_when_open;
use crate::worker::from_manifest::serve_tests::{assert_stopped_clean, RunningWorker};
use crate::worker::from_manifest::test_child::{core_test_child_command, ECHO_TASK, PAUSE_TASK};
use crate::worker::from_manifest::tests::{registered_class, POLL};
use crate::worker::from_manifest::wake_up_seat_tests::manifest_document_of;
use crate::worker::from_manifest::wake_up_tests::{
    assert_nothing_left, start_when_open, workflow_class,
};
use perennial_core_db::db::statement_sites::{
    a_child_acted, outside_the_worker, plan_for_children, sites_of_children, SeenSite, SiteWatch,
    WatchWork,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::classes_database::database_with_classes;
use perennial_core_store::test_support::TestDatabase;

/// How long the worker is idle before the work, to learn the statements of
/// its loops.
const IDLE_WINDOW: Duration = Duration::from_millis(1_500);
/// The claim lease of the worker. A claim whose reply was lost waits for the end
/// of its lease, so the lease is shorter than the bound of the walk
/// ([`super::END_BOUND`]).
const CLAIM_LEASE: Duration = Duration::from_secs(20);
/// The longest that the rows of ended work stay after its end.
const SETTLE_BOUND: Duration = Duration::from_secs(10);

/// The state of the queue entry of an attempt that began.
const BEGUN: i16 = 3;

/// The state of one workflow run, and the quarantine of a run of its database.
const WORK_STOP_SQL: &str = "\
    SELECT r.state, q.quarantine_reason, q.quarantine_detail \
    FROM perennial.perennial_workflow_runs r \
    LEFT JOIN LATERAL (SELECT quarantine_reason, quarantine_detail \
                       FROM perennial.perennial_workflow_runs \
                       WHERE quarantine_reason IS NOT NULL LIMIT 1) q ON true \
    WHERE r.id = $1";

/// The rows of open work, each with its count. Empty when nothing is open
/// and every permit is back.
const LEFT_OPEN_SQL: &str = "\
    SELECT what || ': ' || n FROM (VALUES \
        ('attempt entries', (SELECT count(*) FROM perennial.perennial_attempt_queue)), \
        ('wake-up entries', (SELECT count(*) FROM perennial.perennial_wake_up_queue)), \
        ('inbox items', (SELECT count(*) FROM perennial.perennial_workflow_run_inbox)), \
        ('open waits', (SELECT count(*) FROM perennial.perennial_workflow_run_open_waits)), \
        ('ready steps', (SELECT count(*) FROM perennial.perennial_workflow_run_ready_steps)), \
        ('wait answers', (SELECT count(*) FROM perennial.perennial_workflow_run_wait_answers)), \
        ('quarantines', (SELECT count(*) FROM perennial.perennial_workflow_run_quarantines)), \
        ('limit waiters', (SELECT count(*) FROM perennial.perennial_run_limit_waiters)), \
        ('held places', (SELECT count(*) FROM perennial.perennial_run_limit_places \
                         WHERE holder_id IS NOT NULL)), \
        ('taken permits', (SELECT coalesce(sum(capacity - free), 0) \
                           FROM perennial.perennial_queue_permit_stripes)) \
    ) AS open(what, n) WHERE n <> 0 ORDER BY 1";

/// What a scenario works with.
pub(super) struct Bench {
    pub(super) database: TestDatabase,
    pub(super) pool: CorePool,
    pub(super) task_class: i16,
    pub(super) workflow_class: i16,
}

/// How the work of a workflow run stopped.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum WorkStop {
    /// The run ended in this state.
    Ended(i16),
    /// The run, or a run that it started, stopped in quarantine.
    Quarantined { reason: i16, detail: Value },
}

/// The end of a task run: its outcome code, and its error code when it has
/// one.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct TaskEnd {
    pub(super) outcome: i16,
    pub(super) code: Option<String>,
}

impl Bench {
    /// Sends one task run with one attempt.
    pub(super) async fn send(&self, task: &str, input: &[u8]) -> Uuid {
        outside_the_worker(send_attempts_when_open(
            &self.pool,
            task,
            self.task_class,
            input,
            1,
        ))
        .await
    }

    /// Starts the workflow run of `flow`.
    pub(super) async fn start_flow(&self, flow: &Flow) -> Uuid {
        outside_the_worker(start_when_open(
            &self.pool,
            flow.workflow,
            self.workflow_class,
            &(flow.input)(self),
        ))
        .await
    }

    /// The end of the task run `run`, once it ended. The caller bounds the
    /// wait.
    pub(super) async fn task_end(&self, run: Uuid) -> TaskEnd {
        loop {
            let row = self
                .database
                .client()
                .query_opt(
                    "SELECT e.outcome, c.code FROM perennial.perennial_task_run_ends e \
                     LEFT JOIN perennial.perennial_error_codes c USING (error_code_id) \
                     WHERE e.task_run_id = $1",
                    &[&run],
                )
                .await
                .expect("read the task end");
            match row {
                Some(row) => {
                    return TaskEnd {
                        outcome: row.get(0),
                        code: row.get(1),
                    }
                }
                None => tokio::time::sleep(POLL).await,
            }
        }
    }

    /// The end state of the workflow run `run`, once it ended or stopped in
    /// quarantine. The caller bounds the wait.
    pub(super) async fn run_end(&self, run: Uuid) -> i16 {
        loop {
            let state: i16 = self
                .database
                .client()
                .query_one(
                    "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
                    &[&run],
                )
                .await
                .expect("read the workflow run")
                .get(0);
            match state {
                1 | 2 | 4 => tokio::time::sleep(POLL).await,
                ended_or_quarantined => return ended_or_quarantined,
            }
        }
    }

    /// How the work of the workflow run `run` stopped, once it did. The caller
    /// bounds the wait.
    pub(super) async fn work_stop(&self, run: Uuid) -> WorkStop {
        loop {
            let row = self
                .database
                .client()
                .query_one(WORK_STOP_SQL, &[&run])
                .await
                .expect("read the workflow runs");
            let reason: Option<i16> = row.get(1);
            match (reason, row.get::<_, i16>(0)) {
                (Some(reason), _) => {
                    let detail: Vec<u8> = row.get(2);
                    return WorkStop::Quarantined {
                        reason,
                        detail: serde_json::from_slice(&detail).expect("the detail is JSON"),
                    };
                }
                (None, 1 | 2 | 4) => tokio::time::sleep(POLL).await,
                (None, ended) => return WorkStop::Ended(ended),
            }
        }
    }

    /// Waits until the attempt of the task run `run` began. The caller bounds
    /// the wait: an attempt that ended before it was seen never begins again.
    pub(super) async fn begun(&self, run: Uuid) {
        while self.entry_state(run).await != Some(BEGUN) {
            tokio::time::sleep(POLL).await;
        }
    }

    /// The state of the queue entry of the task run `run`, or none.
    async fn entry_state(&self, run: Uuid) -> Option<i16> {
        self.database
            .client()
            .query_opt(
                "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the entry")
            .map(|row| row.get(0))
    }

    /// The rows of open work now.
    async fn left_open(&self) -> Vec<String> {
        self.database
            .client()
            .query(LEFT_OPEN_SQL, &[])
            .await
            .expect("read the open work")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// The rows of open work that stay past [`SETTLE_BOUND`].
    async fn left_after_settling(&self) -> Vec<String> {
        let settled_by = Instant::now() + SETTLE_BOUND;
        loop {
            let left = self.left_open().await;
            if left.is_empty() || Instant::now() >= settled_by {
                return left;
            }
            tokio::time::sleep(POLL).await;
        }
    }
}

/// What one run of a scenario gave.
#[derive(Debug)]
pub(super) struct RunReport {
    /// The time of the work, from its first call to its last end.
    pub(super) elapsed: Duration,
    /// Whether the act of the order was done.
    pub(super) acted: bool,
    /// The rules that did not hold.
    pub(super) failures: Vec<String>,
    /// The statements of the children before the work.
    pub(super) boot_sites: Vec<SeenSite>,
    /// The statements of the idle worker; only the run with no act has them.
    pub(super) idle_sites: Vec<SeenSite>,
    pub(super) worker_sites: Vec<SeenSite>,
    pub(super) child_sites: Vec<SeenSite>,
}

/// Runs `scenario` once under `order`, on a worker of its own.
pub(super) async fn run_once(scenario: &'static Scenario, order: Order) -> RunReport {
    match tokio::spawn(run_on_its_worker(scenario, order)).await {
        Ok(report) => report,
        Err(ended) => RunReport {
            elapsed: Duration::ZERO,
            acted: true,
            failures: vec![format!("the run panicked: {ended}")],
            boot_sites: Vec::new(),
            idle_sites: Vec::new(),
            worker_sites: Vec::new(),
            child_sites: Vec::new(),
        },
    }
}

/// A worker under watches, with a database and children of its own.
pub(super) struct Served {
    pub(super) bench: Bench,
    watch: SiteWatch,
    pub(super) worker: RunningWorker,
    pids: TestDir,
    place: SemaphorePermit<'static>,
}

impl Served {
    /// Takes a place for the worker ([`WORKER_PLACES`]), starts the worker of
    /// `scenario`, and waits until each of its children ran
    /// a task. `worker_work` and `child_work` are what the watches do.
    ///
    /// # Panics
    ///
    /// When a warm-up task does not end within [`END_BOUND`], or when the
    /// worker ended before it. The text names the task and the cause
    /// ([`WarmUpFailed`](super::warm_up::WarmUpFailed)).
    pub(super) async fn start(
        scenario: &Scenario,
        worker_work: WatchWork,
        child_work: WatchWork,
    ) -> Self {
        let place = WORKER_PLACES
            .acquire()
            .await
            .expect("the places of the walks stay open");
        let database = database_with_classes().await;
        let pids = TestDir::new();
        plan_for_children(pids.path(), database.name(), child_work);
        let command = core_test_child_command(pids.path());
        let mut manifest = manifest_document_of(database.url(), &command, &scenario.children, &[]);
        manifest["claim"]["claim_lease"] =
            json!({"kind": "MICROSECONDS", "micros": CLAIM_LEASE.as_micros()});
        let manifest = parsed(&manifest);
        let watch = SiteWatch::install(database.name(), worker_work);
        let mut worker = RunningWorker::start(manifest, (scenario.definitions)());
        let bench = Bench {
            task_class: registered_class(&database).await,
            workflow_class: workflow_class(&database).await,
            pool: session_core_pool_for_test_url(database.url(), 2),
            database,
        };
        for task in [ECHO_TASK, PAUSE_TASK] {
            let run = bench.send(task, b"{}").await;
            if let Err(failure) = end_of_warm_up(&bench, &mut worker, run, END_BOUND).await {
                worker.request_stop();
                panic!("the warm-up task {task} of {}: {failure}", scenario.name);
            }
        }
        Self {
            bench,
            watch,
            worker,
            pids,
            place,
        }
    }

    /// The statements that the children sent so far.
    fn child_sites(&self) -> Vec<SeenSite> {
        sites_of_children(self.pids.path())
    }

    /// Whether a watch did its act, in the worker or in a child.
    pub(super) fn acted(&self) -> bool {
        self.watch.acted() || a_child_acted(self.pids.path())
    }

    /// Stops the worker, and gives the count of the child processes that it had.
    ///
    /// Errors: the panic of a stop that left work, a child or a connection.
    pub(super) async fn stop(self) -> Result<usize, String> {
        let Self {
            bench,
            watch: _until_the_stop,
            worker,
            pids,
            place: _until_the_stop_ended,
        } = self;
        bench.pool.close();
        let stop = tokio::spawn(async move {
            let stopped = worker.stop().await;
            assert_stopped_clean(&stopped);
            let children = assert_nothing_left(pids.path(), &bench.database).await;
            bench.database.drop().await;
            children
        });
        stop.await
            .map_err(|ended| format!("the stop of the worker: {ended}"))
    }
}

async fn run_on_its_worker(scenario: &'static Scenario, order: Order) -> RunReport {
    let (worker_work, child_work) = order.watches();
    let served = Served::start(scenario, worker_work, child_work).await;
    let (bench, watch) = (&served.bench, &served.watch);
    let boot_sites = served.child_sites();
    let idle_sites = match order {
        Order::NoAct => {
            watch.count_from_now();
            tokio::time::sleep(IDLE_WINDOW).await;
            watch.restart()
        }
        Order::Act { .. } => {
            watch.count_from_now();
            Vec::new()
        }
    };

    let started = Instant::now();
    let mut failures = Vec::new();
    match tokio::time::timeout(END_BOUND, (scenario.drive)(bench)).await {
        Ok(Ok(())) => {}
        Ok(Err(broken)) => failures.push(broken),
        Err(_elapsed) => failures.push(format!("the work did not end within {END_BOUND:?}")),
    }
    let elapsed = started.elapsed();
    let left = bench.left_after_settling().await;
    if !left.is_empty() {
        failures.push(format!("left open: {}", left.join(", ")));
    }
    watch.stop_counting();
    let acted = served.acted();
    let worker_sites = watch.sites();
    let child_sites = served.child_sites();
    if let Err(broken) = served.stop().await {
        failures.push(broken);
    }
    RunReport {
        elapsed,
        acted,
        failures,
        boot_sites,
        idle_sites,
        worker_sites,
        child_sites,
    }
}
