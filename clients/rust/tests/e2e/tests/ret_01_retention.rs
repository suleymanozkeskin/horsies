//! Scenario RET-01 retention: retention under a live worker with the test clock moved past the class periods.
//!
//! A short task and workflow class drop their fact leaves and replay their keys inside the keep window; a forever class
//! keeps its rows and has no range row; an open child keeps its workflow family range pinned, health reports it and the
//! purge of the pinned leaf keeps the whole tree of the child; a reader transaction leaves the detach pending at its
//! bound while the worker sends, claims and ends tasks and a new reader reads. A second test reads each record inside
//! and past its class period: the default period, a longer period, forever.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use perennial::{
    Client, HealthCheckName, HealthCheckStatus, KeyedSendOutcome, KeyedStartOutcome, Once,
    PageRequest, Retention, RunEndKind, RunFilter, RunSummary, SendOutcome, SignalOutcome,
    StartOutcome, TestRuntime, TestSettings, WaitAnswer, WorkflowRunId, WorkflowRunState,
    sets::TestRuntimeReason,
};
use perennial_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use perennial_e2e::harness::{Scenario, WorkerExit, live_worker_id, wait_until, when_range_open};
use perennial_e2e::helpers::wait_for_end;
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::retention::{self as program, GO, Go, KEY_KEEP, PROBE_GATE, RetOut};
use perennial_e2e::programs::retention_periods as periods;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const RETENTION_CHECK_BOUND: Duration = Duration::from_secs(90);
const DAY_SECONDS: u64 = 24 * 60 * 60;
/// The default retention of the public promise (spec/model/definitions.toml, `default_retention`).
const DEFAULT_PERIOD_DAYS: i32 = 7;
/// `perennial_retention_classes.kind` of a class with a period (forever is 2).
const PERIOD_CLASS_KIND: i32 = 1;
/// The ranges of one pass detach and drop one after the other; this is far above the time of the few ranges of the test.
const DROP_PASS_SETTLE: Duration = Duration::from_secs(2);
/// The lock timeout of a partition detach (`DETACH_STATEMENT_TIMEOUT_MICROS` of the core).
const DETACH_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
/// The time from the end of a lock wait until a poll reads it, on a loaded host.
const DETACH_END_MARGIN: Duration = Duration::from_secs(2);
/// A send, or an end write, that waits behind the detach waits for up to the 5 s lock timeout. This bound is well
/// below that, and well above a send-to-end time of a task with an empty body (below 1 s).
const NOT_DELAYED_BOUND: Duration = Duration::from_secs(2);
const READER_LOCK_TIMEOUT: &str = "500ms";
/// A purge pass runs at most once in 60 s, at the end of a maintenance pass that runs every 30 s.
const PURGE_BOUND: Duration = Duration::from_secs(150);

fn workflow_raw(id: &WorkflowRunId) -> uuid::Uuid {
    let text = id.to_string();
    WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("workflow run text {text:?}: {cause}"))
        .0
}

fn task_raw(id: &perennial::TaskRunId) -> uuid::Uuid {
    let text = id.to_string();
    TaskRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("task run text {text:?}: {cause}"))
        .0
}

async fn class_of(url: &str, table: &str, run: uuid::Uuid) -> i32 {
    let client = ledger::connect(url).await.expect("connect for the class");
    let row = client
        .query_one(
            &format!("SELECT retention_class_id::int FROM perennial.{table} WHERE id = $1"),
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
            "SELECT range_id::bigint FROM perennial.perennial_partition_ranges \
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
            "SELECT state::int, purged_at IS NOT NULL FROM perennial.perennial_partition_ranges \
             WHERE range_id = $1::int",
            &[&i32::try_from(range_id).expect("the range id fits i32")],
        )
        .await
        .unwrap_or_else(|cause| panic!("the state of range {range_id}: {cause}"));
    (row.get(0), row.get(1))
}

/// The class, the period, the state and the times of a range beside the database time: what decides its drop.
async fn range_facts(url: &str, range_id: i64) -> String {
    let client = ledger::connect(url)
        .await
        .expect("connect for the range facts");
    let row = client
        .query_one(
            "SELECT format('class %s (%s days) in state %s, ids from %s to %s, closed %s, purged %s, dropped %s, \
             database time %s', r.retention_class_id, c.period_days, r.state, perennial.perennial_uuid_time(r.lower_id), \
             perennial.perennial_uuid_time(r.upper_id), r.closed_at, r.purged_at, r.dropped_at, perennial.perennial_now()) \
             FROM perennial.perennial_partition_ranges r \
             JOIN perennial.perennial_retention_classes c USING (retention_class_id) WHERE r.range_id = $1::int",
            &[&i32::try_from(range_id).expect("the range id fits i32")],
        )
        .await
        .unwrap_or_else(|cause| panic!("the facts of range {range_id}: {cause}"));
    format!("range {range_id} of {}", row.get::<_, String>(0))
}

async fn rows_of(url: &str, table: &str, run: uuid::Uuid) -> i64 {
    let client = ledger::connect(url)
        .await
        .expect("connect for the row count");
    let row = client
        .query_one(
            &format!("SELECT count(*) FROM perennial.{table} WHERE id = $1"),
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
             WHERE n.nspname = 'perennial' AND c.relname LIKE $1",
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
            &format!("SELECT tableoid::regclass::text FROM perennial.{table} WHERE id = $1"),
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
             WHERE n.nspname = 'perennial' AND c.relname = $1",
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
            "SELECT kind::int, period_days::int FROM perennial.perennial_retention_classes \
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
            RunFilter::open_workflow_runs().definition(program::hold_definition()),
            PageRequest::first(10),
        )
        .await
        .ok()?;
    let first = listed.items.first()?;
    let run = match first {
        RunSummary::Workflow(row) => row.run_id.clone(),
        RunSummary::Task(_) => return None,
    };
    Some(program::hold_ref(run))
}

/// One detach statement of a task run leaf that waits for a lock, as the server shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DetachRequest {
    statement: String,
    class_id: i32,
}

/// The detach statements of task run leaves that have a lock request in `pg_locks` that is not granted.
async fn waiting_detaches(url: &str) -> Vec<DetachRequest> {
    let client = ledger::connect(url)
        .await
        .expect("connect for the waiting detaches");
    let rows = client
        .query(
            "SELECT a.pid::text || ' ' || a.query_start::text, a.query FROM pg_stat_activity a \
             WHERE a.datname = current_database() AND a.query LIKE '%perennial_task_runs_c%DETACH PARTITION%' \
             AND EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND NOT l.granted)",
            &[],
        )
        .await
        .expect("the waiting detaches");
    rows.iter()
        .filter_map(|row| {
            let query: String = row.get(1);
            let after = query.split_once("perennial_task_runs_c")?.1;
            let (class_id, rest) = after.split_once(' ')?;
            rest.starts_with("DETACH PARTITION").then(|| DetachRequest {
                statement: row.get(0),
                class_id: class_id
                    .parse()
                    .unwrap_or_else(|cause| panic!("the class id in {query:?}: {cause}")),
            })
        })
        .collect()
}

/// The count of task run rows as a new session reads it, or the lock refusal of the server.
async fn read_task_runs_under_a_lock_timeout(url: &str) -> Result<i64, String> {
    let client = ledger::connect(url)
        .await
        .expect("connect for the read beside the detach");
    client
        .batch_execute(&format!("SET lock_timeout = '{READER_LOCK_TIMEOUT}'"))
        .await
        .expect("the reader lock timeout");
    match client
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
    {
        Ok(row) => Ok(row.get(0)),
        // 55P03 is `lock_not_available`.
        Err(refused) if refused.code().is_some_and(|code| code.code() == "55P03") => {
            Err(refused.to_string())
        }
        Err(cause) => panic!("the read beside the detach: {cause}"),
    }
}

async fn sent_task_run(
    app: &Client,
    mut call: impl FnMut() -> periods::PeriodCall,
) -> periods::PeriodRef {
    match when_range_open(async || app.send(call()).await).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send: {other:?}"),
    }
}

async fn wait_period_end(app: &Client, run: &periods::PeriodRef, label: &str) {
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(value.label, label),
        other => panic!("{label} did not complete: {other:?}"),
    }
}

/// Send the quick task `after` this call, and give the time from the send to the end of its run.
async fn send_to_end(app: &Client, label: &str, retention: Retention, after: Duration) -> Duration {
    tokio::time::sleep(after).await;
    let began = Instant::now();
    let run = match app
        .send(program::quick_task_call(label).retention(retention))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send {label}: {other:?}"),
    };
    assert_eq!(
        wait_task_end(app, &run, STEP_BOUND).await,
        RetOut {
            label: label.to_owned()
        }
    );
    began.elapsed()
}

/// Open the gate of the probe body, and give the time from the gate to the end of its run.
async fn open_probe_to_end(app: &Client, url: &str, run: &program::TaskRef) -> Duration {
    let began = Instant::now();
    ledger::open_gate(url, PROBE_GATE)
        .await
        .expect("the probe gate opens");
    assert_eq!(
        wait_task_end(app, run, STEP_BOUND).await,
        RetOut {
            label: "during-detach".to_owned()
        },
        "probe end"
    );
    began.elapsed()
}

async fn row_gone(url: &str, table: &str, run: uuid::Uuid) -> Option<()> {
    (rows_of(url, table, run).await == 0).then_some(())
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
            let lone_started =
                when_range_open(async || app.start(program::lone_flow_call("lone")).await).await;
            let lone_run = match lone_started {
                StartOutcome::Started(started) => started.run,
                other => panic!("start lone flow: {other:?}"),
            };
            let _steps = rt.run_until_idle(1_000).await.expect("run_until_idle");
            assert_eq!(
                wait_for_end(app, &lone_run, STEP_BOUND).await,
                Ok(RetOut {
                    label: "lone".to_owned()
                })
            );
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

            let task_when = Once::keep("ret01-task-key", KEY_KEEP);
            let keyed_task_sent = when_range_open(async || {
                app.send_keyed(program::keyed_task_call("keyed-task"), task_when.clone())
                    .await
            })
            .await;
            let keyed_task_run = match keyed_task_sent {
                KeyedSendOutcome::Sent(sent) => sent.run,
                other => panic!("send keyed task: {other:?}"),
            };
            assert_eq!(
                wait_task_end(app, &keyed_task_run, STEP_BOUND).await,
                RetOut {
                    label: "keyed-task".to_owned()
                }
            );

            let child_run = wait_until(
                async || held_child_ref(app).await,
                STEP_BOUND,
                "the held child run",
            )
            .await;
            wait_until(
                async || match app.state(&child_run).await {
                    Ok(state) => matches!(state.state, WorkflowRunState::Open(_)).then_some(()),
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
            let task_leaf = leaf_of_row(&url, "perennial_task_runs", short_uuid).await;
            let (task_class, task_range) = range_of(&url, "perennial_task_runs", short_uuid).await;
            let (keyed_class, keyed_range) =
                range_of(&url, "perennial_workflow_runs", keyed_uuid).await;
            let (family_class, family_range) =
                range_of(&url, "perennial_workflow_runs", parent_uuid).await;
            let (child_class, child_range) =
                range_of(&url, "perennial_workflow_runs", child_uuid).await;
            let forever_class = class_of(&url, "perennial_task_runs", forever_uuid).await;
            let lone_uuid = workflow_raw(lone_run.id());
            let keyed_task_uuid = task_raw(keyed_task_run.id());
            assert_eq!(
                range_of(&url, "perennial_task_runs", keyed_task_uuid).await,
                (task_class, task_range)
            );
            assert_eq!(
                range_of(&url, "perennial_workflow_runs", lone_uuid).await,
                (family_class, family_range)
            );
            // guarantee: H9
            assert!(
                child_class == family_class && child_range == family_range,
                "{family_range} {child_range}"
            );
            assert_eq!(retention_rows(&url, family_class).await, (1, Some(1)));
            assert_eq!(retention_rows(&url, keyed_class).await, (1, Some(2)));
            assert_eq!(retention_rows(&url, forever_class).await, (2, None));
            let leaves = leaf_names(&url, &format!("perennial_task_runs_c{task_class}_%")).await;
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
                .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
                .await
                .expect("the reader holds the task table");
            let _advanced = rt
                .clock()
                .advance(Duration::from_secs(15 * DAY_SECONDS))
                .await
                .expect("advance the clock fifteen days");
            let request = wait_until(
                async || waiting_detaches(&url).await.into_iter().next(),
                RETENTION_CHECK_BOUND,
                "a detach of a task run leaf that waits for a lock",
            )
            .await;
            let seen = Instant::now();
            let read = read_task_runs_under_a_lock_timeout(&url).await;
            // guarantee: H2
            assert!(
                read.is_ok(),
                "a new reader was blocked beside the waiting detach: {read:?}"
            );
            let listed = tokio::time::timeout(
                NOT_DELAYED_BOUND,
                app.ops()
                    .list_runs(RunFilter::open_task_runs(), PageRequest::first(10)),
            )
            .await;
            assert!(matches!(listed, Ok(Ok(_))), "{listed:?}");

            // The sends go into the class whose leaf the detach takes out, while its lock request is in the queue.
            let (_, period_days) = retention_rows(&url, request.class_id).await;
            let detached_class = Retention::days(
                u32::try_from(period_days.expect("the detached class has a period"))
                    .expect("a period is positive"),
            );
            assert!(
                waiting_detaches(&url).await.contains(&request),
                "the detach request left the queue before the sends"
            );
            // The send times are 1 s apart: all three are inside the 5 s lock timeout of the detach.
            let (probe_time, first, second, third) = tokio::join!(
                open_probe_to_end(app, &url, &probe_run),
                send_to_end(app, "quick-0", detached_class, Duration::ZERO),
                send_to_end(app, "quick-1", detached_class, Duration::from_secs(1)),
                send_to_end(app, "quick-2", detached_class, Duration::from_secs(2)),
            );
            // guarantee: H2
            assert!(
                first.max(second).max(third) < NOT_DELAYED_BOUND,
                "a send, claim or end waited on the detach: {first:?} {second:?} {third:?}"
            );
            assert!(
                probe_time < NOT_DELAYED_BOUND,
                "the end write of the probe waited on the detach: {probe_time:?}"
            );
            let left = (DETACH_LOCK_TIMEOUT + DETACH_END_MARGIN).saturating_sub(seen.elapsed());
            wait_until(
                async || (!waiting_detaches(&url).await.contains(&request)).then_some(()),
                left,
                "the end of the detach wait at its lock timeout",
            )
            .await;
            // guarantee: H2
            assert!(
                !waiting_detaches(&url).await.contains(&request),
                "the detach still waits after its lock timeout"
            );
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
            // The range waits for its detach, and its leaf still holds the row: nothing deletes rows one by one.
            // guarantee: H1
            assert_eq!(
                rows_of(&url, &task_leaf, short_uuid).await,
                1,
                "the row left its leaf before the detach"
            );
            reader
                .batch_execute("COMMIT")
                .await
                .expect("the reader releases the hold");
            drop(reader);

            // The purge of the pinned workflow leaf removes the ended tree without a child, row by row. The tree of
            // the parent has an open child, so its ended root stays past its period.
            wait_until(
                async || row_gone(&url, "perennial_workflow_runs", lone_uuid).await,
                PURGE_BOUND,
                "the ended lone run purged from the pinned leaf",
            )
            .await;
            // guarantee: H1
            assert_eq!(
                rows_of(&url, "perennial_workflow_runs", lone_uuid).await,
                0,
                "the ended lone run is in the pinned leaf"
            );
            // guarantee: H9
            assert_eq!(
                rows_of(&url, "perennial_workflow_runs", parent_uuid).await,
                1,
                "the parent of an open child was purged"
            );
            let parent_state = app.state(&parent_run).await.expect("the parent state");
            assert!(
                matches!(
                    &parent_state.state,
                    WorkflowRunState::Ended(ended) if ended.end == RunEndKind::Completed
                ),
                "{parent_state:?}"
            );
            let child_state = app.state(&child_run).await.expect("the child state");
            assert!(
                matches!(child_state.state, WorkflowRunState::Open(_)),
                "{child_state:?}"
            );

            let sent_go = app
                .signal(
                    &child_run,
                    GO.with_match_key(
                        Go {
                            label: "family".to_owned(),
                        },
                        "family",
                    ),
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

            assert_eq!(rows_of(&url, "perennial_task_runs", short_uuid).await, 0);
            let leaves = leaf_names(&url, &format!("perennial_task_runs_c{task_class}_%")).await;
            // guarantee: H1
            assert!(
                !leaves.contains(&task_leaf),
                "{task_leaf} still in {leaves:?}"
            );
            assert_eq!(rows_of(&url, "perennial_task_runs", forever_uuid).await, 1);
            let client = ledger::connect(&url)
                .await
                .expect("connect for forever ranges");
            let forever_ranges = client
                .query_one(
                    "SELECT count(*) FROM perennial.perennial_partition_ranges \
                     WHERE retention_class_id = $1::int",
                    &[&forever_class],
                )
                .await
                .expect("the forever class ranges");
            assert_eq!(forever_ranges.get::<_, i64>(0), 0);
            // guarantee: H14
            assert_eq!(rows_of(&url, "perennial_task_runs", forever_uuid).await, 1);

            assert_eq!(
                rows_of(&url, "perennial_workflow_runs", keyed_uuid).await,
                0
            );
            let replay = when_range_open(async || {
                app.start_keyed(program::keyed_flow_call("keyed"), when.clone())
                    .await
            })
            .await;
            match replay {
                KeyedStartOutcome::AlreadyStarted(already) => {
                    // guarantee: S9
                    assert_eq!(already.run, keyed_run);
                }
                other => panic!("replay keyed flow: {other:?}"),
            }

            // The same for a keyed task send: the task record left history with its leaf.
            assert_eq!(
                rows_of(&url, "perennial_task_runs", keyed_task_uuid).await,
                0
            );
            let task_replay = when_range_open(async || {
                app.send_keyed(program::keyed_task_call("keyed-task"), task_when.clone())
                    .await
            })
            .await;
            // guarantee: S9
            assert!(
                matches!(
                    &task_replay,
                    KeyedSendOutcome::AlreadySent(already) if already.run == keyed_task_run
                ),
                "the keyed task send did not replay: {task_replay:?}"
            );
            let starts = ledger::body_starts(&url, Some("ret01_keyed_task"))
                .await
                .expect("the keyed task body starts");
            assert_eq!(
                starts
                    .iter()
                    .map(|start| start.key.as_str())
                    .collect::<Vec<_>>(),
                ["keyed-task"]
            );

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

/// Wait until the range is dropped, then let the pass that dropped it reach its other ranges.
async fn drop_pass_dropped(url: &str, range_id: i64, what: &str) {
    wait_until(
        async || state_is(url, range_id, 4).await,
        RETENTION_CHECK_BOUND,
        what,
    )
    .await;
    tokio::time::sleep(DROP_PASS_SETTLE).await;
}

#[test]
fn ret_01_each_record_lives_its_class_period_after_its_range_closes_and_a_forever_record_stays() {
    let worker = std::thread::Builder::new()
        .name("ret-01-periods".to_owned())
        .stack_size(64 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .expect("the retention test runtime starts");
            runtime.block_on(ret_01_each_record_lives_its_class_period_body());
        })
        .expect("the retention test thread starts");
    if let Err(error) = worker.join() {
        std::panic::resume_unwind(error);
    }
}

async fn ret_01_each_record_lives_its_class_period_body() {
    let mut scenario = Scenario::start(WORKER, "ret01_periods")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        periods::definitions(),
        TestSettings::new(url.clone()),
        async |rt| -> Result<(), TestRuntimeReason> {
            let app = rt.app();
            let default_run = sent_task_run(app, periods::default_call).await;
            let two_day_run = sent_task_run(app, periods::two_day_call).await;
            let month_run = sent_task_run(app, periods::month_call).await;
            let twenty_five_day_run = sent_task_run(app, periods::twenty_five_day_call).await;
            let forever_run = sent_task_run(app, periods::forever_call).await;
            let flow_run =
                match when_range_open(async || app.start(periods::month_flow_call()).await).await {
                    StartOutcome::Started(started) => started.run,
                    other => panic!("start month flow: {other:?}"),
                };
            let _steps = rt.run_until_idle(1_000).await.expect("run_until_idle");
            wait_period_end(app, &default_run, "default").await;
            wait_period_end(app, &two_day_run, "two").await;
            wait_period_end(app, &month_run, "month").await;
            wait_period_end(app, &twenty_five_day_run, "twenty-five").await;
            wait_period_end(app, &forever_run, "forever").await;
            match wait_for_end(app, &flow_run, STEP_BOUND).await {
                Ok(value) => assert_eq!(value.label, "flow"),
                other => panic!("the month flow did not complete: {other:?}"),
            }

            let default_uuid = task_raw(default_run.id());
            let month_uuid = task_raw(month_run.id());
            let forever_uuid = task_raw(forever_run.id());
            let flow_uuid = workflow_raw(flow_run.id());
            // An unset retention takes a class with a period, not forever.
            let default_class = class_of(&url, "perennial_task_runs", default_uuid).await;
            // guarantee: H14
            assert_eq!(
                retention_rows(&url, default_class).await.0,
                PERIOD_CLASS_KIND,
                "an unset retention is not a period class"
            );
            let (_, default_range) = range_of(&url, "perennial_task_runs", default_uuid).await;
            let (_, two_day_range) =
                range_of(&url, "perennial_task_runs", task_raw(two_day_run.id())).await;
            let (_, month_range) = range_of(&url, "perennial_task_runs", month_uuid).await;
            let (_, twenty_five_day_range) = range_of(
                &url,
                "perennial_task_runs",
                task_raw(twenty_five_day_run.id()),
            )
            .await;
            let (_, flow_range) = range_of(&url, "perennial_workflow_runs", flow_uuid).await;

            let selection = Selection {
                program: Program::RetentionPeriods,
                mode: Mode::SharedAsync,
                build: Build::Standard,
            };
            let worker = scenario
                .workers
                .start(selection, "w1", &[])
                .expect("the worker starts");
            let worker_pid = scenario.workers.pid(worker);
            let _worker = live_worker_id(app, worker_pid).await;
            let advance = async |days: u64| {
                let _advanced = rt
                    .clock()
                    .advance(Duration::from_secs(days * DAY_SECONDS))
                    .await
                    .expect("advance the clock");
            };

            // Three days: every range with a period is past its upper id and closes, and each record is 3 days old. A range is
            // dropped a period after that close. A purge may delete the rows of a closed range a period after their end, so
            // each read of a record that stays comes at an age inside its period.
            advance(3).await;
            for range_id in [
                default_range,
                two_day_range,
                month_range,
                twenty_five_day_range,
                flow_range,
            ] {
                wait_until(
                    async || state_is(&url, range_id, 2).await,
                    RETENTION_CHECK_BOUND,
                    &format!("range {range_id} closed"),
                )
                .await;
            }

            // Age 6, 3 days after the close: the 2-day range drops. The default record is inside its 7 days.
            advance(3).await;
            drop_pass_dropped(&url, two_day_range, "the 2-day range dropped").await;
            // guarantee: H1
            assert_eq!(
                rows_of(&url, "perennial_task_runs", default_uuid).await,
                1,
                "the default record left inside 7 days: {}",
                range_facts(&url, default_range).await
            );

            // Age 11, 8 days after the close: past the default period.
            advance(5).await;
            wait_until(
                async || state_is(&url, default_range, 4).await,
                RETENTION_CHECK_BOUND,
                "the range of the default record dropped after 7 days",
            )
            .await;
            // guarantee: H1
            assert_eq!(
                rows_of(&url, "perennial_task_runs", default_uuid).await,
                0,
                "the default record is there after 7 days: {}",
                range_facts(&url, default_range).await
            );
            // guarantee: H14
            assert_eq!(
                rows_of(&url, "perennial_task_runs", forever_uuid).await,
                1,
                "the forever record left"
            );

            // Age 29, 26 days after the close: the 25-day range drops. The 30-day task and workflow records are inside theirs.
            advance(18).await;
            drop_pass_dropped(&url, twenty_five_day_range, "the 25-day range dropped").await;
            // guarantee: H1
            assert_eq!(
                rows_of(&url, "perennial_task_runs", month_uuid).await,
                1,
                "a 30-day task record left inside 30 days: {}",
                range_facts(&url, month_range).await
            );
            assert_eq!(
                range_state(&url, month_range).await.0,
                2,
                "{}",
                range_facts(&url, month_range).await
            );
            // guarantee: H9
            assert_eq!(
                rows_of(&url, "perennial_workflow_runs", flow_uuid).await,
                1,
                "a 30-day workflow run left inside 30 days: {}",
                range_facts(&url, flow_range).await
            );
            assert_eq!(
                range_state(&url, flow_range).await.0,
                2,
                "{}",
                range_facts(&url, flow_range).await
            );
            // guarantee: H14
            assert_eq!(
                rows_of(&url, "perennial_task_runs", forever_uuid).await,
                1,
                "the forever record left"
            );
            // The record of the unset retention had the default class of 7 days.
            assert_eq!(
                retention_rows(&url, default_class).await,
                (PERIOD_CLASS_KIND, Some(DEFAULT_PERIOD_DAYS))
            );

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
