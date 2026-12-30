//! The metric of recorded steps against the wake-up records, on PostgreSQL 18.2
//! with the core test child (real processes) and a served metrics endpoint. A
//! wake-up that died with its child, and one that ended at a database failure,
//! have their steps only in their records: the worker reads them after the end
//! is written. A read that fails costs the metric those steps and nothing else.
//! The worker and its children reach the database through a fault proxy.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::metrics_scrape::free_port;
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::loss_bodies::{INLINE_ABORT_ONCE_FLOW, INLINE_TASK};
use super::test_child::{core_test_child_command, LINGER_FLOW, PAUSE_TASK};
use super::tests::{until, END_WAIT, POLL};
use super::wake_up_seat_tests::{
    app_definitions, counter_total, manifest_document_of, Children, Workflow,
};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, workflow_class,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::{WaitTarget, WorkflowForm};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::TestDatabase;

/// The pause of the task step of the database failure test: its wake-up
/// suspends at once, long before the step ends.
const STEP_PAUSE_MICROS: u64 = 2_000_000;

/// A worker of the core test child that serves its metrics and reaches its new
/// database through a fault proxy.
struct MeteredWorker {
    database: TestDatabase,
    proxy: TaskFaultProxy,
    pid_directory: TestDir,
    worker: RunningWorker,
    port: u16,
    class: i16,
    pool: CorePool,
}

impl MeteredWorker {
    /// Starts a worker of `children` for the durable function `flow`, with
    /// wake-ups of `mode` that do not linger, whose step runs `task`.
    async fn start(
        children: &Children,
        flow: &'static str,
        mode: ExecutionMode,
        task: (&'static str, ExecutionMode),
    ) -> Self {
        let database = TestDatabase::create_empty().await;
        let proxy = TaskFaultProxy::start_for_url(database.url()).await;
        let pid_directory = TestDir::new();
        let command = core_test_child_command(pid_directory.path());
        let tasks = [task];
        let url = proxy.proxy_url_for(database.url());
        let mut document = manifest_document_of(&url, &command, children, &tasks);
        let port = free_port();
        document["metrics_endpoint"] =
            json!({"kind": "LISTEN_ADDRESS", "host": "127.0.0.1", "port": port});
        document["recovery"]["wake_up_linger_micros"] = json!(0);
        let workflow = Workflow {
            name: flow,
            form: WorkflowForm::DurableFunction,
            mode,
            steps: vec![WaitTarget::Task(task.0.to_owned())],
        };
        let worker =
            RunningWorker::start(parsed(&document), app_definitions(&tasks, vec![workflow]));
        let class = workflow_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        Self {
            database,
            proxy,
            pid_directory,
            worker,
            port,
            class,
            pool,
        }
    }

    /// Starts a run of `flow` with `input` and waits until it completed.
    async fn complete(&self, flow: &str, input: &Value) {
        let input = input.to_string();
        let run = start_when_open(&self.pool, flow, self.class, input.as_bytes()).await;
        let detail = ended_workflow_run(&self.pool, run).await;
        assert_eq!(detail.run.state, WorkflowRunState::Completed);
    }

    /// The seat end and the steps of each wake-up record, in the order of the
    /// wake-ups.
    async fn records(&self) -> Vec<(SeatEndCode, i64)> {
        self.database
            .client()
            .query(
                "SELECT ended_how, steps_recorded::bigint \
                 FROM perennial.perennial_workflow_run_wake_ups ORDER BY wake_up_generation",
                &[],
            )
            .await
            .expect("read the wake-up records")
            .iter()
            .map(|row| {
                let ended_how = SeatEndCode::from_db_code(row.get(0)).expect("a seat end code");
                (ended_how, row.get(1))
            })
            .collect()
    }

    /// Waits until the worker counted the end of `wake_ups` wake-ups, then until
    /// its metric of recorded steps is `expected`. Gives the last value of the
    /// metric, which is another one when the wait ended first.
    async fn steps_in_the_metric(&self, wake_ups: usize, expected: i64) -> i64 {
        let wake_ups = i64::try_from(wake_ups).expect("a few wake-ups");
        until("every wake-up in the metrics", END_WAIT, || async {
            counter_total(self.port, "perennial_workflow_wake_ups_total").await == wake_ups
        })
        .await;
        let give_up_at = tokio::time::Instant::now() + END_WAIT;
        loop {
            let counted = counter_total(self.port, "perennial_workflow_steps_recorded_total").await;
            if counted == expected || tokio::time::Instant::now() >= give_up_at {
                return counted;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Stops the worker cleanly, checks that nothing of it is left and drops the
    /// database.
    async fn stop(self) {
        self.pool.close();
        let stopped = self.worker.stop().await;
        assert_stopped_clean(&stopped);
        let _children = assert_nothing_left(self.pid_directory.path(), &self.database).await;
        drop(self.proxy);
        self.database.drop().await;
    }
}

/// A worker for one run of [`INLINE_ABORT_ONCE_FLOW`]: a shared async child for
/// its first wake-up, which dies with that child, and an isolated one for the
/// wake-ups after the blame.
async fn worker_of_the_inline_abort() -> MeteredWorker {
    let children = Children {
        isolated: 1,
        shared_async: 1,
        shared_thread: 0,
    };
    let mode = ExecutionMode::SharedAsync;
    MeteredWorker::start(
        &children,
        INLINE_ABORT_ONCE_FLOW,
        mode,
        (INLINE_TASK, ExecutionMode::SharedAsync),
    )
    .await
}

/// Runs [`INLINE_ABORT_ONCE_FLOW`] to its end on `worker`: the body of its
/// inline step ends the child process once.
async fn complete_with_one_dead_child(worker: &MeteredWorker) {
    let flags = TestDir::new();
    let flag = flags.file("abort-once");
    std::fs::write(&flag, b"").expect("write the abort flag");
    worker
        .complete(INLINE_ABORT_ONCE_FLOW, &json!({ "abort_flag": flag }))
        .await;
}

/// The steps of the first of `records`, which must have ended with `ended_how`
/// after at least one step, and the steps of all of them.
fn first_and_all(records: &[(SeatEndCode, i64)], ended_how: SeatEndCode) -> (i64, i64) {
    let all: i64 = records.iter().map(|(_, steps)| steps).sum();
    match records {
        [(first, steps), ..] if *first == ended_how && *steps > 0 => (*steps, all),
        other => panic!("the first wake-up ends as {ended_how:?} after a step: {other:?}"),
    }
}

/// A child that dies reports no steps. The worker writes the record of the dead
/// wake-up, and the metric gets the steps of that record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_metric_has_the_steps_of_a_wake_up_that_died_with_its_child() {
    let worker = worker_of_the_inline_abort().await;
    complete_with_one_dead_child(&worker).await;
    let records = worker.records().await;
    let (_lost, all) = first_and_all(&records, SeatEndCode::CrashedAloneInFreshChildProcess);
    assert_eq!(worker.steps_in_the_metric(records.len(), all).await, all);
    worker.stop().await;
}

/// The suspend of the first wake-up loses its reply, so its engine fails with no
/// report, and its host ends it as a database failure. The metric gets the step
/// that the wake-up started from its record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_metric_has_the_steps_of_a_wake_up_that_ended_at_a_database_failure() {
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let mode = ExecutionMode::Isolated;
    let worker = MeteredWorker::start(&children, LINGER_FLOW, mode, (PAUSE_TASK, mode)).await;
    // The answer of the release for a suspend of a run with no timer.
    worker
        .proxy
        .arm(WireFaultRule::ResetOnNextReplyContaining(b"SUSPENDED"));
    worker
        .complete(LINGER_FLOW, &json!({ "micros": STEP_PAUSE_MICROS }))
        .await;
    assert_eq!(worker.proxy.fired().0, 1, "one suspend lost its reply");
    let records = worker.records().await;
    let (_failed, all) = first_and_all(&records, SeatEndCode::DatabaseCallFailed);
    assert_eq!(worker.steps_in_the_metric(records.len(), all).await, all);
    worker.stop().await;
}

/// The read of the record loses its connection. The metric misses the steps of
/// that wake-up; the run completes, and the worker stops as any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_read_of_a_record_costs_the_metric_its_steps_and_nothing_else() {
    let worker = worker_of_the_inline_abort().await;
    // The name of the column of that read, which no other statement has. The dead child
    // gives the first read of this worker, and the first use of a statement on a
    // connection always sends the names.
    worker.proxy.arm(WireFaultRule::ResetOnNextReplyContaining(
        b"steps_of_record",
    ));
    complete_with_one_dead_child(&worker).await;
    until(
        "the read of the record loses its reply",
        END_WAIT,
        || async { worker.proxy.fired().0 == 1 },
    )
    .await;
    let records = worker.records().await;
    let (lost, all) = first_and_all(&records, SeatEndCode::CrashedAloneInFreshChildProcess);
    let others = all - lost;
    assert_eq!(
        worker.steps_in_the_metric(records.len(), others).await,
        others
    );
    worker.stop().await;
}
