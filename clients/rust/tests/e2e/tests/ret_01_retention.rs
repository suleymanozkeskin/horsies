//! Scenario RET-01 retention: retention under a live worker with the test clock moved past the class periods.

use std::collections::BTreeSet;
use std::time::Duration;

use horsies::{
    Client, HealthCheckName, HealthCheckStatus, KeyedStartOutcome, Once, PageRequest, RunFilter,
    RunSummary, SendOutcome, SignalOutcome, StartOutcome, TestRuntime, TestRuntimeReason,
    TestSettings, WaitAnswer, WorkflowRunId, WorkflowRunStatus,
};
use horsies_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use horsies_e2e::harness::{Scenario, WorkerExit, live_worker_id, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::retention::{self as program, GO, Go, KEY_KEEP, PROBE_GATE, RetOut};
use horsies_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const RETENTION_CHECK_BOUND: Duration = Duration::from_secs(90);
const DAY_SECONDS: u64 = 24 * 60 * 60;

fn workflow_raw(id: &WorkflowRunId) -> uuid::Uuid {
    let text = id.to_string();
    WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("workflow run text {text:?}: {cause}"))
        .0
}

fn task_raw(id: &horsies::TaskRunId) -> uuid::Uuid {
    let text = id.to_string();
    TaskRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("task run text {text:?}: {cause}"))
        .0
}

async fn class_of(url: &str, table: &str, run: uuid::Uuid) -> i32 {
    let client = ledger::connect(url).await.expect("connect for the class");
    let row = client
        .query_one(
            &format!("SELECT retention_class_id::int FROM horsies.{table} WHERE id = $1"),
            &[&run],
        )
        .await
        .unwrap_or_else(|cause| panic!("the class of {table} {run}: {cause}"));
    row.get(0)
}

async fn range_of(url: &str, table: &str, run: uuid::Uuid) -> (i32, i64) {
    let class_id = class_of(url, table, run).await;
    let client = ledger::connect(url).await.expect("connect for the range");
    let row = client
        .query_one(
            "SELECT range_id::bigint FROM horsies.horsies_partition_ranges \
             WHERE retention_class_id = $1::int AND lower_id <= $2::uuid AND $2::uuid < upper_id",
            &[&class_id, &run],
        )
        .await
        .unwrap_or_else(|cause| panic!("the range of {table} {run} (class {class_id}): {cause}"));
    (class_id, row.get(0))
}

async fn range_state(url: &str, range_id: i64) -> (i32, bool) {
    let client = ledger::connect(url)
        .await
        .expect("connect for the range state");
    let row = client
        .query_one(
            "SELECT state::int, purged_at IS NOT NULL FROM horsies.horsies_partition_ranges \
             WHERE range_id = $1::int",
            &[&i32::try_from(range_id).expect("the range id fits i32")],
        )
        .await
        .unwrap_or_else(|cause| panic!("the state of range {range_id}: {cause}"));
    (row.get(0), row.get(1))
}

async fn rows_of(url: &str, table: &str, run: uuid::Uuid) -> i64 {
    let client = ledger::connect(url)
        .await
        .expect("connect for the row count");
    let row = client
        .query_one(
            &format!("SELECT count(*) FROM horsies.{table} WHERE id = $1"),
            &[&run],
        )
        .await
        .unwrap_or_else(|cause| panic!("the count of {table} {run}: {cause}"));
    row.get(0)
}

async fn leaf_names(url: &str, pattern: &str) -> BTreeSet<String> {
    let client = ledger::connect(url).await.expect("connect for the leaves");
    let rows = client
        .query(
            "SELECT c.relname FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' AND c.relname LIKE $1",
            &[&pattern],
        )
        .await
        .expect("the partition leaves");
    rows.iter().map(|row| row.get(0)).collect()
}

async fn leaf_of_row(url: &str, table: &str, run: uuid::Uuid) -> String {
    let client = ledger::connect(url)
        .await
        .expect("connect for the leaf of a row");
    let row = client
        .query_one(
            &format!("SELECT tableoid::regclass::text FROM horsies.{table} WHERE id = $1"),
            &[&run],
        )
        .await
        .unwrap_or_else(|cause| panic!("the leaf of {table} {run}: {cause}"));
    let text: String = row.get(0);
    text.split_once('.')
        .map(|(_, name)| name.to_owned())
        .unwrap_or(text)
}

async fn detach_pending(url: &str, leaf_name: &str) -> bool {
    let client = ledger::connect(url)
        .await
        .expect("connect for the detach state");
    let row = client
        .query_one(
            "SELECT coalesce(bool_or(i.inhdetachpending), false) FROM pg_inherits i \
             JOIN pg_class c ON c.oid = i.inhrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'horsies' AND c.relname = $1",
            &[&leaf_name],
        )
        .await
        .unwrap_or_else(|cause| panic!("the detach state of {leaf_name}: {cause}"));
    row.get(0)
}

async fn retention_rows(url: &str, class_id: i32) -> (i32, Option<i32>) {
    let client = ledger::connect(url)
        .await
        .expect("connect for the retention class");
    let row = client
        .query_one(
            "SELECT kind::int, period_days::int FROM horsies.horsies_retention_classes \
             WHERE retention_class_id = $1::int",
            &[&class_id],
        )
        .await
        .unwrap_or_else(|cause| panic!("the retention class {class_id}: {cause}"));
    (row.get(0), row.get(1))
}

async fn wait_task_end(app: &Client, run: &program::TaskRef, bound: Duration) -> RetOut {
    match app.wait(run, bound).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the task did not complete: {other:?}"),
    }
}

async fn state_is(url: &str, range_id: i64, wanted: i32) -> Option<()> {
    (range_state(url, range_id).await.0 == wanted).then_some(())
}

async fn family_closed(url: &str, range_id: i64) -> Option<()> {
    matches!(range_state(url, range_id).await.0, 2 | 4).then_some(())
}

async fn held_child_ref(app: &Client) -> Option<program::RetRef> {
    let listed = app
        .ops()
        .list_runs(
            RunFilter::workflow_runs().definition(program::hold_definition()),
            PageRequest::first(10),
        )
        .await
        .ok()?;
    let first = listed.items.first()?;
    let run = match first {
        RunSummary::Workflow(row) => row.run.clone(),
        RunSummary::Task(_) => return None,
    };
    Some(program::hold_ref(run))
}

#[test]
fn ret_01_short_classes_drop_keyed_replay_pinned_projects_and_a_forever_class_survive_under_a_live_worker()
 {
    let worker = std::thread::Builder::new()
        .name("ret-01-retention".to_owned())
        .stack_size(64 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .expect("the retention test runtime starts");
            runtime.block_on(ret_01_short_classes_drop_keyed_replay_pinned_projects_and_a_forever_class_survive_under_a_live_worker_body());
        })
        .expect("the retention test thread starts");
    if let Err(error) = worker.join() {
        std::panic::resume_unwind(error);
    }
}

async fn ret_01_short_classes_drop_keyed_replay_pinned_projects_and_a_forever_class_survive_under_a_live_worker_body()
 {
    let mut scenario = Scenario::start(WORKER, "ret01_retention")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(url.clone()),
        async |rt| -> Result<(), TestRuntimeReason> {
            let app = rt.app();
            let when = Once::keep("ret01-key", KEY_KEEP);
            let keyed_started = when_range_open(async || {
                app.start_keyed(program::keyed_flow_call("keyed"), when.clone())
                    .await
            })
            .await;
            let keyed_run = match keyed_started {
                KeyedStartOutcome::Started(started) => started.run,
                other => panic!("start keyed flow: {other:?}"),
            };
            let short_started =
                when_range_open(async || app.send(program::short_task_call("short")).await).await;
            let short_run = match short_started {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("send short task: {other:?}"),
            };
            let forever_started =
                when_range_open(async || app.send(program::forever_task_call("forever")).await)
                    .await;
            let forever_run = match forever_started {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("send forever task: {other:?}"),
            };
            let parent_started =
                when_range_open(async || app.start(program::parent_call("family")).await).await;
            let parent_run = match parent_started {
                StartOutcome::Started(started) => started.run,
                other => panic!("start parent: {other:?}"),
            };
            let _steps = rt.run_until_idle(1_000).await.expect("run_until_idle");
            assert_eq!(
                wait_for_end(app, &keyed_run, STEP_BOUND).await,
                Ok(RetOut {
                    label: "keyed".to_owned()
                })
            );
            assert_eq!(
                wait_task_end(app, &short_run, STEP_BOUND).await,
                RetOut {
                    label: "short".to_owned()
                }
            );
            assert_eq!(
                wait_task_end(app, &forever_run, STEP_BOUND).await,
                RetOut {
                    label: "forever".to_owned()
                }
            );
            assert_eq!(
                wait_for_end(app, &parent_run, STEP_BOUND).await,
                Ok(RetOut {
                    label: "family".to_owned()
                })
            );

            let selection = Selection {
                program: Program::Retention,
                mode: Mode::SharedAsync,
                build: Build::Standard,
            };
            let worker = scenario
                .workers
                .start(selection, "w1", &[])
                .expect("the worker starts");
            let worker_pid = scenario.workers.pid(worker);
            let _worker = live_worker_id(app, worker_pid).await;
            let probe_started =
                when_range_open(async || app.send(program::probe_task_call("during-detach")).await)
                    .await;
            let probe_run = match probe_started {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("send probe: {other:?}"),
            };
            wait_until(
                async || {
                    let starts = ledger::body_starts(&url, Some("ret01_probe"))
                        .await
                        .expect("the probe body starts");
                    starts
                        .iter()
                        .any(|start| start.key == "during-detach")
                        .then_some(())
                },
                STEP_BOUND,
                "the probe task body standing at its gate",
            )
            .await;

            let child_run = wait_until(
                async || held_child_ref(app).await,
                STEP_BOUND,
                "the held child run",
            )
            .await;
            wait_until(
                async || match app.state(&child_run).await {
                    Ok(state) => matches!(state.state, WorkflowRunStatus::Open(_)).then_some(()),
                    Err(_) => None,
                },
                STEP_BOUND,
                "the held child open",
            )
            .await;

            let short_uuid = task_raw(short_run.id());
            let keyed_uuid = workflow_raw(keyed_run.id());
            let parent_uuid = workflow_raw(parent_run.id());
            let child_uuid = workflow_raw(child_run.id());
            let forever_uuid = task_raw(forever_run.id());
            let task_leaf = leaf_of_row(&url, "horsies_task_runs", short_uuid).await;
            let (task_class, task_range) = range_of(&url, "horsies_task_runs", short_uuid).await;
            let (keyed_class, keyed_range) =
                range_of(&url, "horsies_workflow_runs", keyed_uuid).await;
            let (family_class, family_range) =
                range_of(&url, "horsies_workflow_runs", parent_uuid).await;
            let (child_class, child_range) =
                range_of(&url, "horsies_workflow_runs", child_uuid).await;
            let forever_class = class_of(&url, "horsies_task_runs", forever_uuid).await;
            // guarantee: H9
            assert!(
                child_class == family_class && child_range == family_range,
                "{family_range} {child_range}"
            );
            assert_eq!(retention_rows(&url, family_class).await, (1, Some(1)));
            assert_eq!(retention_rows(&url, keyed_class).await, (1, Some(2)));
            assert_eq!(retention_rows(&url, forever_class).await, (2, None));
            let leaves = leaf_names(&url, &format!("horsies_task_runs_c{task_class}_%")).await;
            assert!(leaves.contains(&task_leaf), "{task_leaf} not in {leaves:?}");

            let _advanced = rt
                .clock()
                .advance(Duration::from_secs(2 * DAY_SECONDS))
                .await
                .expect("advance the clock two days");
            wait_until(
                async || state_is(&url, task_range, 2).await,
                RETENTION_CHECK_BOUND,
                "the short task range closed",
            )
            .await;
            wait_until(
                async || state_is(&url, keyed_range, 2).await,
                RETENTION_CHECK_BOUND,
                "the keyed two-day class range closed",
            )
            .await;
            assert!(
                matches!(range_state(&url, family_range).await.0, 1 | 5),
                "{:?}",
                range_state(&url, family_range).await
            );
            let health = app.ops().health().await.expect("health");
            let pinned = health
                .checks
                .iter()
                .find(|check| check.name == HealthCheckName::PinnedRanges)
                .expect("the pinned ranges check");
            // guarantee: H3
            assert!(
                pinned.status == HealthCheckStatus::Passing
                    && pinned.detail.contains("ranges are pinned (limit 64)"),
                "{pinned:?}"
            );
            // guarantee: H3
            assert!(
                pinned
                    .detail
                    .contains("the oldest open run that pins one is"),
                "{pinned:?}"
            );

            let reader = ledger::connect(&url)
                .await
                .expect("connect for the reader hold");
            reader
                .batch_execute("SET idle_in_transaction_session_timeout = '0'")
                .await
                .expect("the reader session timeout");
            reader
                .batch_execute("BEGIN")
                .await
                .expect("the reader transaction begins");
            let _held = reader
                .query_one("SELECT count(*) FROM horsies.horsies_task_runs", &[])
                .await
                .expect("the reader holds the task table");
            let _advanced = rt
                .clock()
                .advance(Duration::from_secs(15 * DAY_SECONDS))
                .await
                .expect("advance the clock fifteen days");
            wait_until(
                async || state_is(&url, task_range, 3).await,
                RETENTION_CHECK_BOUND,
                "the task range marked detaching",
            )
            .await;
            // guarantee: H2
            assert!(
                detach_pending(&url, &task_leaf).await,
                "the timed-out detach is pending"
            );
            ledger::open_gate(&url, PROBE_GATE)
                .await
                .expect("the probe gate opens");
            let probe_end = wait_task_end(app, &probe_run, STEP_BOUND).await;
            assert_eq!(
                probe_end,
                RetOut {
                    label: "during-detach".to_owned()
                },
                "probe end"
            );
            reader
                .batch_execute("COMMIT")
                .await
                .expect("the reader releases the hold");
            drop(reader);

            let sent_go = app
                .signal(
                    &child_run,
                    GO.with(Go {
                        label: "family".to_owned(),
                    })
                    .match_key("family"),
                )
                .await;
            assert!(
                matches!(&sent_go, SignalOutcome::Signaled(_)),
                "{sent_go:?}"
            );
            let child_end = wait_for_end(app, &child_run, STEP_BOUND).await;
            assert_eq!(
                child_end,
                Ok(RetOut {
                    label: "family".to_owned()
                }),
                "child end"
            );

            wait_until(
                async || state_is(&url, task_range, 4).await,
                RETENTION_CHECK_BOUND,
                "the short task range dropped",
            )
            .await;
            wait_until(
                async || state_is(&url, keyed_range, 4).await,
                RETENTION_CHECK_BOUND,
                "the keyed workflow range dropped",
            )
            .await;
            wait_until(
                async || family_closed(&url, family_range).await,
                RETENTION_CHECK_BOUND,
                "the workflow family range closed after the child ended",
            )
            .await;
            assert_eq!(range_state(&url, family_range).await.0, 2);

            assert_eq!(rows_of(&url, "horsies_task_runs", short_uuid).await, 0);
            let leaves = leaf_names(&url, &format!("horsies_task_runs_c{task_class}_%")).await;
            // guarantee: H1
            assert!(
                !leaves.contains(&task_leaf),
                "{task_leaf} still in {leaves:?}"
            );
            assert_eq!(rows_of(&url, "horsies_task_runs", forever_uuid).await, 1);
            let client = ledger::connect(&url)
                .await
                .expect("connect for forever ranges");
            let forever_ranges = client
                .query_one(
                    "SELECT count(*) FROM horsies.horsies_partition_ranges \
                     WHERE retention_class_id = $1::int",
                    &[&forever_class],
                )
                .await
                .expect("the forever class ranges");
            assert_eq!(forever_ranges.get::<_, i64>(0), 0);
            // guarantee: H14
            assert_eq!(rows_of(&url, "horsies_task_runs", forever_uuid).await, 1);

            assert_eq!(rows_of(&url, "horsies_workflow_runs", keyed_uuid).await, 0);
            let replay = when_range_open(async || {
                app.start_keyed(program::keyed_flow_call("keyed"), when.clone())
                    .await
            })
            .await;
            match replay {
                KeyedStartOutcome::Started(started) => {
                    // guarantee: S9
                    assert!(
                        started.already_started && started.run == keyed_run,
                        "{started:?}"
                    );
                }
                other => panic!("replay keyed flow: {other:?}"),
            }

            let exit = scenario
                .workers
                .get(worker)
                .terminate()
                .expect("the worker stops");
            assert!(
                matches!(exit, WorkerExit::Code(0)),
                "{exit:?}: {}",
                scenario.workers.get(worker).log_tail()
            );
            assert_eq!(
                scenario
                    .workers
                    .get(worker)
                    .leaked_children()
                    .expect("check leaked children"),
                Vec::<u32>::new(),
                "w1 left child processes"
            );
            Ok(())
        },
    )
    .await;
    scope.expect("the test runtime passes");
    scenario.finish().expect("the scenario finishes clean");
}
