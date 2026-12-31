//! The fleet gauges on a database: the read of the fleet (`read_fleet`) and
//! `GET /metrics` of the web handler, on a migrated database that holds one
//! live worker, three queues and the task runs that a test sends.

use super::db_tests::{handler_on, send_plain_task, ALLOWED};
use super::{AccessGrant, Bytes, Method, RequestParts, StatusCode, Verdict};
use crate::cluster_gauges::fleet::FleetReading;
use crate::cluster_gauges::fleet::{failed_queries, read_fleet, QueryOutcome, WaitingCount};
use crate::web::WebHandler;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The text of `GET /metrics` as `grant`, with its status and content type.
async fn scrape(handler: &WebHandler, grant: AccessGrant) -> (StatusCode, String, String) {
    let request = RequestParts {
        method: Method::GET,
        path: "/metrics".to_owned(),
        raw_query: None,
        intent_header: None,
        content_type: None,
        host: None,
        body: Bytes::new(),
        base_path: String::new(),
    };
    let parts = handler.handle(request, grant).await;
    let content_type = parts
        .headers
        .iter()
        .find(|(name, _)| name.as_str() == "content-type")
        .map(|(_, value)| value.to_str().unwrap_or("").to_owned())
        .unwrap_or_default();
    (
        parts.status,
        String::from_utf8_lossy(&parts.body).into_owned(),
        content_type,
    )
}

fn answered<T>(outcome: &QueryOutcome<T>) -> &T {
    match outcome {
        QueryOutcome::Answered { value, .. } => value,
        QueryOutcome::Failed { cause, .. } => panic!("the query failed: {cause}"),
    }
}

fn waiting_exactly(reading: &FleetReading) -> Vec<u64> {
    answered(&reading.queue_tasks)
        .due
        .iter()
        .filter_map(|(_, work)| match work.count() {
            WaitingCount::Exactly(waiting) if waiting > 0 => Some(waiting),
            WaitingCount::Exactly(_) | WaitingCount::PastLimit => None,
        })
        .collect()
}

#[tokio::test]
async fn the_read_of_the_fleet_gives_the_queue_names_the_waiting_task_and_the_live_worker() {
    let fx = TaskSendFixture::new().await;
    let _sent = send_plain_task(&fx).await;

    let reading = read_fleet(&fx.core).await;

    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    assert_eq!(reading.queue_names, ["capped", "default", "secondary"]);
    assert_eq!(waiting_exactly(&reading), [1]);
    assert_eq!(answered(&reading.oldest_waiting).len(), 1);
    let workers = answered(&reading.workers);
    assert_eq!(workers.workers.len(), 1);
    assert!(answered(&reading.workflows).is_empty());
    assert!(answered(&reading.schedules).is_empty());
}

#[tokio::test]
async fn the_read_of_the_fleet_on_a_database_with_no_task_run_counts_no_waiting_task() {
    let fx = TaskSendFixture::new().await;

    let reading = read_fleet(&fx.core).await;

    assert!(failed_queries(&reading).is_empty());
    assert!(waiting_exactly(&reading).is_empty());
    assert!(answered(&reading.oldest_waiting).is_empty());
}

/// Sends one `task_name` task of `priority`, due `due_in_seconds` from now
/// (negative: already due).
async fn send_due_in(fx: &TaskSendFixture, task_name: &str, priority: i16, due_in_seconds: i64) {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendDue, TaskSendItem,
    };
    let item = TaskSendItem {
        priority,
        due: TaskSendDue::At(chrono::Utc::now() + chrono::Duration::seconds(due_in_seconds)),
        ..TaskSendItem::new(task_name, fx.period_14d_class, b"{}".to_vec())
    };
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let _sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
}

/// The wait of a class is the age of its oldest due entry over every
/// priority of its route. An entry that is not due yet gives no wait.
#[tokio::test]
async fn the_oldest_due_entry_across_priorities_is_the_wait_of_its_class() {
    use crate::cluster_gauges::fleet::ClassKey;
    use perennial_core_model::core::task::ExecutionMode;
    let fx = TaskSendFixture::new().await;
    for (priority, due_in_seconds) in [(1, -30), (50, -300), (50, -100), (90, 600)] {
        send_due_in(&fx, "plain_task", priority, due_in_seconds).await;
    }
    send_due_in(&fx, "shared_task", 100, 120).await;

    let reading = read_fleet(&fx.core).await;

    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let ages = answered(&reading.oldest_waiting);
    let [isolated] = ages.as_slice() else {
        panic!("only the class with a due entry has an age: {ages:?}");
    };
    assert_eq!(
        isolated.class,
        ClassKey {
            queue: "default".to_owned(),
            execution: ExecutionMode::Isolated,
        }
    );
    let seconds = isolated.age.as_secs_f64();
    assert!(
        (300.0..330.0).contains(&seconds),
        "the oldest due entry is the one due 300 s ago: {seconds} s"
    );
}

#[tokio::test]
async fn the_metrics_route_renders_the_fleet_gauges_in_the_prometheus_text_form() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let _sent = send_plain_task(&fx).await;

    let (status, text, content_type) = scrape(&handler, ALLOWED).await;

    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(content_type.starts_with("text/plain"), "{content_type}");
    assert!(
        text.contains(r#"status="WAITING"} 1"#),
        "a waiting task is a series of perennial_queue_tasks: {text}"
    );
    assert!(text.contains("perennial_queue_tasks{"), "{text}");
    assert!(text.contains("perennial_fleet_workers{"), "{text}");
    assert!(
        text.contains(r#"perennial_fleet_query_failed{query="queue_tasks"} 0"#),
        "{text}"
    );
}

#[tokio::test]
async fn a_scrape_within_the_read_interval_renders_the_last_read_and_reads_nothing() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let (_status, first, _type) = scrape(&handler, ALLOWED).await;
    let _sent = send_plain_task(&fx).await;

    let (status, second, _type) = scrape(&handler, ALLOWED).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        first, second,
        "a task sent after the first read changes no gauge before the next read"
    );
}

#[tokio::test]
async fn the_metrics_route_is_for_a_viewer_only() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let refused = AccessGrant {
        view: Verdict::Refused,
        act: Verdict::NotAsked,
    };

    let (status, text, _type) = scrape(&handler, refused).await;

    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    assert!(!text.contains("perennial_queue_tasks"), "{text}");
}

/// The same gauge that a scrape renders for a failed query.
const SCHEDULES_FAILED: &str = r#"perennial_fleet_query_failed{query="schedules"}"#;

/// The count that a rendered scrape gives for the failed schedule query.
fn schedules_failed(text: &str) -> &str {
    text.lines()
        .find_map(|line| line.strip_prefix(SCHEDULES_FAILED))
        .map(str::trim)
        .unwrap_or_else(|| panic!("a series of the failed schedule query: {text}"))
}

/// Makes the schedule query of the fleet read fail in every read.
async fn break_the_schedule_query(fx: &TaskSendFixture) {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "ALTER TABLE perennial.perennial_schedule_state RENAME TO perennial_schedule_state_gone",
        )
        .await
        .expect("rename the table of the schedule query");
}

#[tokio::test]
async fn two_concurrent_first_scrapes_share_one_read() {
    let fx = TaskSendFixture::new().await;
    break_the_schedule_query(&fx).await;
    let handler = handler_on(fx.pool.url());

    let (first, second, third) = tokio::join!(
        scrape(&handler, ALLOWED),
        scrape(&handler, ALLOWED),
        scrape(&handler, ALLOWED)
    );

    for (status, text, _type) in [&first, &second, &third] {
        assert_eq!(*status, StatusCode::OK, "{text}");
        assert_eq!(
            schedules_failed(text),
            "1",
            "one read ran, so the failed query is counted once"
        );
    }
    assert_eq!(first.1, second.1);
    assert_eq!(second.1, third.1);
}

#[tokio::test]
async fn a_scrape_that_ends_during_its_read_leaves_the_read_to_the_next_scrape() {
    let fx = TaskSendFixture::new().await;
    break_the_schedule_query(&fx).await;
    let handler = handler_on(fx.pool.url());

    // The first scrape is polled once, which starts its connect, and is
    // dropped before its read ends.
    tokio::select! {
        biased;
        _ = scrape(&handler, ALLOWED) => panic!("the scrape cannot end in one poll"),
        () = tokio::task::yield_now() => {}
    }
    let (status, text, _type) = scrape(&handler, ALLOWED).await;

    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("perennial_fleet_workers{"), "{text}");
    assert_eq!(
        schedules_failed(&text),
        "1",
        "the dropped scrape kept no read; the next scrape ran the one read"
    );
}

#[tokio::test]
async fn a_statement_past_its_timeout_fails_its_query_alone() {
    use std::sync::Arc;
    use std::time::Duration;

    use perennial_core_db::db::{
        parse_connection_url, ConnectPlan, ConnectPurpose, ConnectionAge, ConnectionEnvironment,
        CorePool, IdlePing, PoolPlan, PoolRole, PoolSizing, Reserve, StatementProtocol,
    };
    use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

    let fx = TaskSendFixture::new().await;
    let env = ConnectionEnvironment::isolated();
    let settings = parse_connection_url(fx.pool.url(), &env)
        .expect("url")
        .with_connect_timeout(Duration::from_secs(5));
    let connect = ConnectPlan::load(
        &settings,
        &env,
        &DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
    )
    .expect("plan");
    let short_pool = CorePool::on_checkout_runtime(
        PoolPlan {
            role: PoolRole::Main,
            sizing: PoolSizing::new(2, Reserve::NoReserve).expect("sizing"),
            // It also bounds the opening of a connection and each query, on a loaded machine too.
            checkout_wait: Duration::from_secs(2),
            idle_ping: IdlePing::Off,
            max_age: ConnectionAge::Unlimited,
            idle_close: perennial_core_model::core::config::idle_close::IdleClose::Never,
            protocol: StatementProtocol::PreparedPerConnection,
        },
        Arc::new(connect),
    );
    let mut lock_client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let tx = lock_client.transaction().await.expect("open lock tx");
    tx.batch_execute("LOCK TABLE perennial.perennial_workflow_runs IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("lock workflow runs");

    let reading = read_fleet(&short_pool).await;
    tx.rollback().await.expect("release lock");
    short_pool.close();

    assert!(
        matches!(reading.workflows, QueryOutcome::Failed { .. }),
        "locked workflows query timed out: {:?}",
        reading.workflows
    );
    assert!(matches!(reading.queue_tasks, QueryOutcome::Answered { .. }));
    assert!(matches!(
        reading.oldest_waiting,
        QueryOutcome::Answered { .. }
    ));
    assert!(matches!(
        reading.wake_up_backlog,
        QueryOutcome::Answered { .. }
    ));
    assert!(matches!(reading.workers, QueryOutcome::Answered { .. }));
    assert!(matches!(reading.schedules, QueryOutcome::Answered { .. }));
}

#[tokio::test]
async fn a_statement_refused_by_the_server_fails_its_query_alone() {
    let fx = TaskSendFixture::new().await;
    break_the_schedule_query(&fx).await;

    let reading = read_fleet(&fx.core).await;

    let QueryOutcome::Failed { cause, .. } = &reading.schedules else {
        panic!(
            "renamed schedule table fails the schedules query: {:?}",
            reading.schedules
        );
    };
    assert!(cause.contains("perennial_schedule_state"), "{cause}");
    assert!(matches!(reading.queue_tasks, QueryOutcome::Answered { .. }));
    assert!(matches!(
        reading.oldest_waiting,
        QueryOutcome::Answered { .. }
    ));
    assert!(matches!(
        reading.wake_up_backlog,
        QueryOutcome::Answered { .. }
    ));
    assert!(matches!(reading.workers, QueryOutcome::Answered { .. }));
    assert!(matches!(reading.workflows, QueryOutcome::Answered { .. }));
}

/// Inserts one worker snapshot row for `worker_id` using `write_worker_state_snapshot`.
async fn write_test_snapshot(
    fx: &TaskSendFixture,
    worker_id: i32,
    seats_isolated: i32,
    seats_shared_async: i32,
    seats_down: i32,
    telemetry_state: perennial_core_store::broker::worker_state::TelemetryState,
    queue_ids: Vec<i16>,
    children: Vec<perennial_core_store::broker::worker_state::ChildProcessFact>,
) {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::worker_state::{
        write_worker_state_snapshot, HandlerChildSnapshotState, WorkerStateSnapshot,
    };

    let snapshot = WorkerStateSnapshot {
        worker_id,
        snapshot_at: None,
        worker_started_at: chrono::Utc::now(),
        memory_bytes: None,
        children_memory_bytes: None,
        pid: 1234,
        cpu_millicores: None,
        children_cpu_millicores: None,
        attempts_running: 0,
        attempts_claimed: 0,
        wake_ups_running: 0,
        seats_isolated,
        seats_shared_async,
        seats_shared_thread: 0,
        seats_down,
        child_process_count: i32::try_from(children.len()).expect("len"),
        tasks_without_body_count: 0,
        telemetry_state,
        handler_child_state: HandlerChildSnapshotState::Off,
        queue_ids,
        children,
        tasks_without_body: Vec::new(),
        hostname: "fleet-test".to_owned(),
        profile_name: Some("default".to_owned()),
        app_databases_without_listen: Vec::new(),
    };
    let _at = write_worker_state_snapshot(&fx.core, StatementLog::Off, &snapshot)
        .await
        .expect("write worker snapshot");
}

#[tokio::test]
async fn an_unreadable_worker_snapshot_refuses_only_the_workers_part_and_names_the_worker() {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::ops::worker_facts::{read_worker_facts, WorkerFactsError};
    use perennial_core_store::broker::worker_state::TelemetryState;

    let fx = TaskSendFixture::new().await;
    let worker_id = fx.ids.worker_id;
    write_test_snapshot(
        &fx,
        worker_id,
        2,
        0,
        0,
        TelemetryState::Serving,
        vec![fx.ids.queues["default"]],
        Vec::new(),
    )
    .await;

    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    // relax the snapshot checks
    perennial_core_store::test_support::broken_rows::lift_checks(
        &client,
        "perennial_worker_states",
        &[
            "perennial_worker_states_counts",
            "perennial_worker_states_telemetry_known",
            "perennial_worker_states_child_list",
        ],
    )
    .await;

    // 1. Unknown child mode in child_modes refuses and names the worker.
    client
        .execute(
            "UPDATE perennial.perennial_worker_states \
             SET child_pids = ARRAY[100], child_modes = ARRAY[99::smallint], \
                 child_states = ARRAY[1::smallint], child_occupants = ARRAY[0::smallint], \
                 child_stuck = ARRAY[0::smallint] \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("write bad child mode");
    let err = read_worker_facts(&fx.core, StatementLog::Off)
        .await
        .expect_err("unknown child mode refuses");
    assert!(matches!(err, WorkerFactsError::StoredFact { worker_id: w, .. } if w == worker_id));
    assert!(
        err.to_string().contains(&format!("worker {worker_id}")),
        "{err}"
    );

    // 2. Mismatched child arrays refuse and name the worker.
    client
        .execute(
            "UPDATE perennial.perennial_worker_states \
             SET child_modes = ARRAY[1::smallint], child_states = ARRAY[]::smallint[] \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("write mismatched child arrays");
    let err = read_worker_facts(&fx.core, StatementLog::Off)
        .await
        .expect_err("mismatched arrays refuse");
    assert!(
        err.to_string().contains(&format!("worker {worker_id}")),
        "{err}"
    );

    // 3. A draining child with no drain clock refuses and names the worker.
    // relax the drain clock check
    perennial_core_store::test_support::broken_rows::lift_checks(
        &client,
        "perennial_worker_states",
        &["perennial_worker_states_child_drain_clocks"],
    )
    .await;
    client
        .execute(
            "UPDATE perennial.perennial_worker_states \
             SET child_pids = ARRAY[100], child_modes = ARRAY[2::smallint], \
                 child_states = ARRAY[2::smallint], child_occupants = ARRAY[1::smallint], \
                 child_stuck = ARRAY[1::smallint], child_drain_started_at = ARRAY[]::timestamptz[], \
                 child_drain_deadline = ARRAY[]::timestamptz[] \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("write a draining child with no drain clock");
    let err = read_worker_facts(&fx.core, StatementLog::Off)
        .await
        .expect_err("a draining child with no drain clock refuses");
    assert!(
        err.to_string().contains(&format!("worker {worker_id}"))
            && err.to_string().contains("no drain clock"),
        "{err}"
    );

    // 4. Negative seats_down refuses ONLY the workers part of read_fleet.
    client
        .execute(
            "UPDATE perennial.perennial_worker_states \
             SET seats_down = -1, child_pids = ARRAY[]::int[], child_modes = ARRAY[]::smallint[], \
                 child_states = ARRAY[]::smallint[], child_occupants = ARRAY[]::smallint[], \
                 child_stuck = ARRAY[]::smallint[] \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("write negative seats_down");
    let reading = read_fleet(&fx.core).await;
    let QueryOutcome::Failed { cause, .. } = &reading.workers else {
        panic!("expected workers query to fail: {:?}", reading.workers);
    };
    assert!(cause.contains("seats_down"), "{cause}");
    assert!(matches!(reading.queue_tasks, QueryOutcome::Answered { .. }));
    assert!(matches!(
        reading.oldest_waiting,
        QueryOutcome::Answered { .. }
    ));
    assert!(matches!(
        reading.wake_up_backlog,
        QueryOutcome::Answered { .. }
    ));
    assert!(matches!(reading.workflows, QueryOutcome::Answered { .. }));
    assert!(matches!(reading.schedules, QueryOutcome::Answered { .. }));
}

#[tokio::test]
async fn queue_tasks_count_live_rows_per_status_queue_and_execution_mode() {
    use crate::cluster_gauges::fleet::{ClassKey, ClusterCap, SeatedWork};
    use perennial_core_model::core::task::ExecutionMode;
    use perennial_core_store::test_support::sql;
    use perennial_core_telemetry::telemetry::labels::LiveTaskStatus;

    let fx = TaskSendFixture::new().await;
    for _ in 0..3 {
        let _ = send_plain_task(&fx).await;
    }
    send_due_in(&fx, "shared_task", 50, -10).await;
    for _ in 0..2 {
        send_due_in(&fx, "capped_task", 50, -10).await;
    }
    // Move two default/isolated rows to Claimed (2) and Running (3).
    let claimed_id = send_plain_task(&fx).await;
    let running_id = send_plain_task(&fx).await;
    for (id, state) in [(claimed_id, 2_i16), (running_id, 3_i16)] {
        sql::query(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = $2, worker_id = $3, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = CASE WHEN $2 = 3 THEN perennial.perennial_now() ELSE NULL END, \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1",
        )
        .bind(id)
        .bind(state)
        .bind(fx.ids.worker_id)
        .execute(&fx.pool)
        .await
        .expect("update attempt state");
    }
    // One permit of the capped queue is in use.
    sql::query(
        "UPDATE perennial.perennial_queue_permit_stripes s SET free = s.free - 1 \
          FROM perennial.perennial_queue_permit_pools p \
          JOIN perennial.perennial_queues q ON q.queue_id = p.queue_id \
         WHERE s.pool_id = p.pool_id AND s.stripe = 1 AND q.name = 'capped'",
    )
    .execute(&fx.pool)
    .await
    .expect("take a permit");

    let reading = read_fleet(&fx.core).await;
    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let tasks = answered(&reading.queue_tasks);
    let waiting_of = |queue: &str, execution: ExecutionMode| {
        tasks
            .due
            .iter()
            .find(|(k, _)| k.queue == queue && k.execution == execution)
            .map(|(_, work)| work.count())
    };
    assert_eq!(
        waiting_of("default", ExecutionMode::Isolated),
        Some(WaitingCount::Exactly(3))
    );
    assert_eq!(
        waiting_of("default", ExecutionMode::SharedAsync),
        Some(WaitingCount::Exactly(1))
    );
    assert_eq!(
        waiting_of("capped", ExecutionMode::Isolated),
        Some(WaitingCount::Exactly(2))
    );
    let default_iso = ClassKey {
        queue: "default".to_owned(),
        execution: ExecutionMode::Isolated,
    };
    assert!(tasks
        .other
        .contains(&(default_iso.clone(), LiveTaskStatus::Claimed, 1)));
    assert!(tasks
        .other
        .contains(&(default_iso, LiveTaskStatus::Running, 1)));
    let caps: Vec<(&str, u64)> = tasks
        .caps
        .queues
        .iter()
        .map(|(queue, cap)| (queue.as_str(), cap.in_use))
        .collect();
    assert_eq!(caps, [("capped", 1)]);
    assert_eq!(tasks.caps.cluster, ClusterCap::NoCap);
    assert_eq!(
        tasks.seated,
        [SeatedWork {
            worker_id: fx.ids.worker_id,
            execution: ExecutionMode::Isolated,
            count: 1,
        }],
        "a claimed attempt has no seat yet"
    );
}

#[tokio::test]
async fn schedules_give_the_age_of_each_last_run_and_group_data_schedules() {
    use crate::cluster_gauges::fleet::ScheduleRun;
    use perennial_core_store::test_support::sql;

    let fx = TaskSendFixture::new().await;
    let task_name_id = fx.ids.task_names["plain_task"];
    let class_id = fx.period_14d_class;
    for (id, name, owner, last_fire_age_s) in [
        (101_i32, "nightly", 1_i16, Some(90_i64)),
        (102_i32, "hourly", 1_i16, None),
        (103_i32, "data_old", 2_i16, Some(120_i64)),
        (104_i32, "data_new", 2_i16, Some(30_i64)),
    ] {
        sql::query(
            "INSERT INTO perennial.perennial_schedule_names (schedule_name_id, name) VALUES ($1, $2)",
        )
        .bind(id)
        .bind(name)
        .execute(&fx.pool)
        .await
        .expect("insert schedule name");
        sql::query(
            "INSERT INTO perennial.perennial_schedule_definitions ( \
                 schedule_name_id, command_id, request_digest, created_at, task_name_id, \
                 catch_up, retention_class_id, owner, target_kind, input, pattern, time_zone, \
                 schedule_set \
             ) VALUES ( \
                 $1, \
                 CASE WHEN $2::smallint = 2 THEN gen_random_uuid() ELSE NULL END, \
                 gen_random_uuid(), perennial.perennial_now(), $3, 1, $4, $2, 1, \
                 '\\x007b7d'::bytea, '*/5 * * * *', 'UTC', \
                 CASE WHEN $2::smallint = 1 THEN 'test-set' ELSE NULL END \
             )",
        )
        .bind(id)
        .bind(owner)
        .bind(task_name_id)
        .bind(class_id)
        .execute(&fx.pool)
        .await
        .expect("insert schedule definition");
        sql::query(
            "INSERT INTO perennial.perennial_schedule_state ( \
                 schedule_name_id, next_fire_at, last_fire_at, last_fire_subject_id, \
                 fire_count, skipped_since_fire, firing_state, config_hash, updated_at, fire_deferred \
             ) VALUES ( \
                 $1, \
                 clock_timestamp() + interval '60 seconds', \
                 CASE WHEN $2::bigint IS NULL THEN NULL \
                      ELSE clock_timestamp() - make_interval(secs => $2::double precision) END, \
                 CASE WHEN $2::bigint IS NULL THEN NULL ELSE gen_random_uuid() END, \
                 CASE WHEN $2::bigint IS NULL THEN 0 ELSE 1 END, \
                 0, 1, decode(repeat('00', 32), 'hex'), perennial.perennial_now(), false \
             )",
        )
        .bind(id)
        .bind(last_fire_age_s)
        .execute(&fx.pool)
        .await
        .expect("insert schedule state");
    }

    let reading = read_fleet(&fx.core).await;
    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let runs = answered(&reading.schedules);
    assert_eq!(
        runs.len(),
        2,
        "hourly never ran; two data schedules collapse to one: {runs:?}"
    );
    let nightly = runs.iter().find_map(|r| match r {
        ScheduleRun::OwnedByCode { name, age } if name == "nightly" => Some(*age),
        ScheduleRun::OwnedByCode { .. } | ScheduleRun::OwnedByData { .. } => None,
    });
    let data = runs.iter().find_map(|r| match r {
        ScheduleRun::OwnedByData { age } => Some(*age),
        ScheduleRun::OwnedByCode { .. } => None,
    });
    let nightly_s = nightly.expect("nightly ran").as_secs_f64();
    let data_s = data.expect("data schedule ran").as_secs_f64();
    assert!((85.0..120.0).contains(&nightly_s), "{nightly_s}");
    assert!((25.0..60.0).contains(&data_s), "{data_s}");
}

#[tokio::test]
async fn the_class_parts_give_workers_seats_in_use_waits_and_coverage() {
    use crate::cluster_gauges::fleet::{render_fleet, FleetErrors};
    use perennial_core_model::core::task::ExecutionMode;
    use perennial_core_store::broker::worker_state::{
        ChildDrainClock, ChildProcessFact, ChildState, TelemetryState,
    };
    use perennial_core_store::test_support::sql;

    let fx = TaskSendFixture::new().await;
    let w1 = fx.ids.worker_id;
    let w2: i32 = sql::query_scalar(
        "INSERT INTO perennial.perennial_workers ( \
             worker_id, pid, hostname, process_name, capabilities, booted_at, alive_at, beat_count, schema_version, death_span, settle_span, claim_lease \
         ) VALUES (nextval('perennial.perennial_worker_id'), 9002, 'h2', 'w2', '\\x'::bytea, perennial.perennial_now(), perennial.perennial_now(), 1, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds') \
         RETURNING worker_id",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("insert w2");
    let w_dead: i32 = sql::query_scalar(
        "INSERT INTO perennial.perennial_workers ( \
             worker_id, pid, hostname, process_name, capabilities, booted_at, alive_at, dead_at, beat_count, schema_version, death_span, settle_span, claim_lease \
         ) VALUES (nextval('perennial.perennial_worker_id'), 9003, 'h3', 'w3', '\\x'::bytea, perennial.perennial_now(), perennial.perennial_now(), perennial.perennial_now(), 1, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds') \
         RETURNING worker_id",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("insert w_dead");

    let default_qid = fx.ids.queues["default"];
    write_test_snapshot(
        &fx,
        w1,
        2,
        40,
        0,
        TelemetryState::Serving,
        vec![default_qid],
        vec![
            ChildProcessFact {
                pid: 101,
                mode: ExecutionMode::Isolated,
                state: ChildState::Serving,
                occupants: 2,
                stuck: 0,
                drain: ChildDrainClock::NoDrainClock,
            },
            ChildProcessFact {
                pid: 102,
                mode: ExecutionMode::SharedAsync,
                state: ChildState::Serving,
                occupants: 7,
                stuck: 0,
                drain: ChildDrainClock::NoDrainClock,
            },
        ],
    )
    .await;
    write_test_snapshot(
        &fx,
        w2,
        4,
        0,
        1,
        TelemetryState::Serving,
        vec![default_qid],
        vec![ChildProcessFact {
            pid: 201,
            mode: ExecutionMode::Isolated,
            state: ChildState::Serving,
            occupants: 1,
            stuck: 0,
            drain: ChildDrainClock::NoDrainClock,
        }],
    )
    .await;
    write_test_snapshot(
        &fx,
        w_dead,
        10,
        0,
        0,
        TelemetryState::Serving,
        vec![default_qid],
        Vec::new(),
    )
    .await;
    // Served class (default/SHARED_ASYNC) and unserved class (capped/ISOLATED).
    send_due_in(&fx, "shared_task", 50, -30).await;
    send_due_in(&fx, "capped_task", 50, -45).await;

    let reading = read_fleet(&fx.core).await;
    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let text = render_fleet(&reading, &FleetErrors::default()).expect("render");
    assert!(
        text.contains("perennial_fleet_workers{state=\"serving\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("perennial_fleet_workers{state=\"degraded\"} 1\n"),
        "{text}"
    );
    assert!(
        text.contains("perennial_fleet_seats{execution=\"ISOLATED\"} 6\n"),
        "{text}"
    );
    assert!(
        text.contains("perennial_fleet_seats{execution=\"SHARED_ASYNC\"} 40\n"),
        "{text}"
    );
    assert!(
        text.contains("perennial_fleet_seats_in_use{execution=\"ISOLATED\"} 3\n"),
        "{text}"
    );
    assert!(
        text.contains("perennial_fleet_seats_in_use{execution=\"SHARED_ASYNC\"} 7\n"),
        "{text}"
    );
    assert!(
        text.contains(
            "perennial_fleet_unserved_classes{queue=\"default\",execution=\"SHARED_ASYNC\"} 0\n"
        ),
        "{text}"
    );
    assert!(
        text.contains(
            "perennial_fleet_unserved_classes{queue=\"capped\",execution=\"ISOLATED\"} 1\n"
        ),
        "{text}"
    );
}

/// The waiting wake-ups and the unserved gauge of one read, for the class of the
/// workflow `wf.main`.
async fn wake_ups_of_the_class(harness: &GraphTestHarness) -> (WaitingCount, String) {
    use crate::cluster_gauges::fleet::{render_fleet, FleetErrors};
    use perennial_core_model::core::task::ExecutionMode;

    let reading = read_fleet(&harness.pool).await;
    let (_class, work) = answered(&reading.wake_up_backlog)
        .due
        .iter()
        .find(|(class, _)| {
            class.queue == "default" && class.execution == ExecutionMode::SharedAsync
        })
        .expect("the class has a wake-up route");
    let text = render_fleet(&reading, &FleetErrors::default()).expect("render");
    let unserved: String = text
        .lines()
        .filter(|line| line.starts_with("perennial_fleet_unserved_classes{"))
        .collect();
    (work.count(), unserved)
}

/// A run that sleeps keeps its entry in the wake-up queue until its time. The
/// entry waits for no worker: it is not counted, and it makes no class unserved.
#[tokio::test]
async fn a_run_that_sleeps_is_no_waiting_wake_up_and_needs_no_worker() {
    let harness = GraphTestHarness::default_harness().await;
    let _run = harness.start_graph("wf.main", 1, b"{}").await;

    let due = wake_ups_of_the_class(&harness).await;
    let moved = perennial_core_store::test_support::connect(harness.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = due_at + interval '1 day'",
            &[],
        )
        .await
        .expect("the run sleeps for a day");
    let asleep = wake_ups_of_the_class(&harness).await;

    assert_eq!(moved, 1);
    let series = "perennial_fleet_unserved_classes{queue=\"default\",execution=\"SHARED_ASYNC\"} 1";
    assert_eq!(due, (WaitingCount::Exactly(1), series.to_owned()));
    assert_eq!(asleep, (WaitingCount::Exactly(0), String::new()));
    harness.teardown().await;
}

/// A retry in its backoff has an entry that no worker can claim yet: it is no
/// waiting work, and it has no age. The metric counts it with the due entries.
#[tokio::test]
async fn an_entry_that_is_due_later_is_not_waiting_work() {
    use crate::cluster_gauges::fleet::{render_fleet, ClassKey, DueWork, FleetErrors};
    use perennial_core_model::core::task::ExecutionMode;
    use perennial_core_store::test_support::sql;

    let fx = TaskSendFixture::new().await;
    let _due = send_plain_task(&fx).await;
    let _later = send_plain_task(&fx).await;
    let due_later = |count: i64| {
        let pool = fx.pool.clone();
        async move {
            sql::query(
                "UPDATE perennial.perennial_attempt_queue \
                    SET due_at = perennial.perennial_now() + interval '1 hour' \
                  WHERE task_run_id IN (SELECT task_run_id FROM perennial.perennial_attempt_queue \
                                         WHERE due_at <= perennial.perennial_now() \
                                         ORDER BY task_run_id DESC LIMIT $1)",
            )
            .bind(count)
            .execute(&pool)
            .await
            .expect("move the due time");
        }
    };
    let class_of_the_task = |reading: &FleetReading| {
        let tasks = answered(&reading.queue_tasks);
        let is_it = |class: &ClassKey| {
            class.queue == "default" && class.execution == ExecutionMode::Isolated
        };
        let due = tasks.due.iter().find(|(class, _)| is_it(class));
        let later = tasks.later.iter().find(|(class, _)| is_it(class));
        (
            due.expect("the class has a route").1,
            later.expect("the class has a route").1,
        )
    };

    due_later(1).await;
    let one_due = read_fleet(&fx.core).await;
    due_later(1).await;
    let none_due = read_fleet(&fx.core).await;

    let (due, later) = class_of_the_task(&one_due);
    assert_eq!(
        (due.count(), later),
        (WaitingCount::Exactly(1), WaitingCount::Exactly(1))
    );
    assert!(due.oldest().is_some());
    assert_eq!(
        class_of_the_task(&none_due),
        (DueWork::Nothing, WaitingCount::Exactly(2))
    );
    let text = render_fleet(&none_due, &FleetErrors::default()).expect("render");
    assert!(
        text.contains(
            "perennial_queue_tasks{queue=\"default\",execution=\"ISOLATED\",status=\"WAITING\"} 2\n"
        ),
        "{text}"
    );
}

#[tokio::test]
async fn the_waiting_and_oldest_task_statements_use_the_claim_index_without_a_seq_scan() {
    use crate::cluster_gauges::fleet::{
        FLEET_COUNT_LIMIT, READ_OLDEST_WAITING_TASK, READ_WAITING_TASKS,
    };
    use perennial_core_store::test_support::sql;

    let fx = TaskSendFixture::new().await;
    let default_qid = fx.ids.queues["default"];
    let capped_qid = fx.ids.queues["capped"];
    let default_route: i32 = sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
    )
    .bind(default_qid)
    .fetch_one(&fx.pool)
    .await
    .expect("default route");
    let capped_route: i32 = sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
    )
    .bind(capped_qid)
    .fetch_one(&fx.pool)
    .await
    .expect("capped route");
    let task_name_id = fx.ids.task_names["plain_task"];
    sql::query(
        "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
         VALUES ($1, 50), ($2, 50) ON CONFLICT DO NOTHING",
    )
    .bind(default_route)
    .bind(capped_route)
    .execute(&fx.pool)
    .await
    .expect("route priorities");
    // Seed rows across routes plus claimed rows and VACUUM ANALYZE so the planner
    // chooses index scans on perennial_attempt_queue_claim over a full seq scan.
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
             origin, suspect_count, retention_class_id \
         ) \
         SELECT gen_random_uuid(), perennial.perennial_now() - interval '10 seconds', \
                CASE WHEN g % 2 = 0 THEN $1 ELSE $2 END, $3, 50, 1, 1, 0, 1, 0, $4 \
         FROM generate_series(1, 2000) AS g",
    )
    .bind(default_route)
    .bind(capped_route)
    .bind(task_name_id)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await
    .expect("seed waiting rows");
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
             origin, suspect_count, retention_class_id, worker_id, claim_generation, \
             claimed_at, lease_until \
         ) \
         SELECT gen_random_uuid(), perennial.perennial_now() - interval '10 seconds', \
                $1, $2, 50, 2, 1, 1, 1, 0, $3, $4, \
                nextval('perennial.perennial_claim_generation'), \
                perennial.perennial_now(), perennial.perennial_now() + interval '60 seconds' \
         FROM generate_series(1, 8000)",
    )
    .bind(default_route)
    .bind(task_name_id)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .expect("seed claimed rows");
    sql::query("VACUUM ANALYZE perennial.perennial_attempt_queue")
        .execute(&fx.pool)
        .await
        .expect("vacuum analyze");

    let waiting_sql = READ_WAITING_TASKS
        .sql()
        .replace("$1", &(FLEET_COUNT_LIMIT + 1).to_string());
    let oldest_sql = READ_OLDEST_WAITING_TASK.sql().to_owned();
    for (name, literal) in [
        ("READ_WAITING_TASKS", waiting_sql),
        ("READ_OLDEST_WAITING_TASK", oldest_sql),
    ] {
        let plan: serde_json::Value =
            sql::query_scalar(&format!("EXPLAIN (FORMAT JSON) {literal}"))
                .fetch_one(&fx.pool)
                .await
                .expect("explain");
        let text = plan.to_string();
        assert!(
            text.contains("perennial_attempt_queue_claim"),
            "{name} must probe perennial_attempt_queue_claim: {text}"
        );
        assert!(
            !text.contains(
                "\"Node Type\":\"Seq Scan\",\"Relation Name\":\"perennial_attempt_queue\""
            ),
            "{name} must not seq scan perennial_attempt_queue: {text}"
        );
    }
}

#[tokio::test]
async fn the_fleet_counts_claimed_and_parked_tasks_exactly_beside_a_waiting_backlog() {
    use crate::cluster_gauges::fleet::{render_fleet, FleetErrors};
    use perennial_core_store::test_support::sql;

    let fx = TaskSendFixture::new().await;
    let default_qid = fx.ids.queues["default"];
    let default_route: i32 = sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes \
         WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
    )
    .bind(default_qid)
    .fetch_one(&fx.pool)
    .await
    .expect("default route");
    let task_name_id = fx.ids.task_names["plain_task"];

    // Seed 15,000 parked (state 4) rows + 2,000 waiting rows + 3 claimed rows.
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, workflow_run_id, due_at, parked_at, route_id, task_name_id, priority, \
             state, attempt, claims, origin, suspect_count, retention_class_id, step_seq \
         ) \
         SELECT gen_random_uuid(), gen_random_uuid(), perennial.perennial_now(), perennial.perennial_now(), \
                $1, $2, 50, 4, 1, 0, 4, 0, $3, 1 \
         FROM generate_series(1, 15000)",
    )
    .bind(default_route)
    .bind(task_name_id)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await
    .expect("seed parked rows");
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
             origin, suspect_count, retention_class_id \
         ) \
         SELECT gen_random_uuid(), perennial.perennial_now(), $1, $2, 50, 1, 1, 0, 1, 0, $3 \
         FROM generate_series(1, 2000)",
    )
    .bind(default_route)
    .bind(task_name_id)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await
    .expect("seed waiting rows");
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue ( \
             task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
             origin, suspect_count, retention_class_id, worker_id, claim_generation, \
             claimed_at, lease_until \
         ) \
         SELECT gen_random_uuid(), perennial.perennial_now(), $1, $2, 50, 2, 1, 1, 1, 0, $3, $4, \
                nextval('perennial.perennial_claim_generation'), \
                perennial.perennial_now(), perennial.perennial_now() + interval '60 seconds' \
         FROM generate_series(1, 3)",
    )
    .bind(default_route)
    .bind(task_name_id)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .execute(&fx.pool)
    .await
    .expect("seed claimed rows");
    sql::query("VACUUM ANALYZE perennial.perennial_attempt_queue")
        .execute(&fx.pool)
        .await
        .expect("vacuum analyze");

    // Pin the rendered fleet counts for both claimed (3) and parked (15000) entries.
    let reading = read_fleet(&fx.core).await;
    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let rendered = render_fleet(&reading, &FleetErrors::default()).expect("render");
    assert!(
        rendered.contains(
            "perennial_queue_tasks{queue=\"default\",execution=\"ISOLATED\",status=\"CLAIMED\"} 3\n"
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            "perennial_queue_tasks{queue=\"default\",execution=\"ISOLATED\",status=\"WAITS_FOR_WORKFLOW_RUN\"} 15000\n"
        ),
        "{rendered}"
    );
}

#[tokio::test]
async fn the_workers_part_counts_live_workers_with_telemetry_down_from_snapshots() {
    use crate::cluster_gauges::fleet::{render_fleet, FleetErrors};
    use perennial_core_store::broker::worker_state::TelemetryState;
    use perennial_core_store::test_support::sql;

    let fx = TaskSendFixture::new().await;
    let qid = fx.ids.queues["default"];
    let w_down_1 = fx.ids.worker_id;
    let w_down_2: i32 = sql::query_scalar(
        "INSERT INTO perennial.perennial_workers ( \
             worker_id, pid, hostname, process_name, capabilities, booted_at, alive_at, beat_count, schema_version, death_span, settle_span, claim_lease \
         ) VALUES (nextval('perennial.perennial_worker_id'), 9101, 'h2', 'w-down-2', '\\x'::bytea, perennial.perennial_now(), perennial.perennial_now(), 1, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds') \
         RETURNING worker_id",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("w_down_2");
    let w_recovered: i32 = sql::query_scalar(
        "INSERT INTO perennial.perennial_workers ( \
             worker_id, pid, hostname, process_name, capabilities, booted_at, alive_at, beat_count, schema_version, death_span, settle_span, claim_lease \
         ) VALUES (nextval('perennial.perennial_worker_id'), 9102, 'h3', 'w-rec', '\\x'::bytea, perennial.perennial_now(), perennial.perennial_now(), 1, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds') \
         RETURNING worker_id",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("w_recovered");
    let w_dead: i32 = sql::query_scalar(
        "INSERT INTO perennial.perennial_workers ( \
             worker_id, pid, hostname, process_name, capabilities, booted_at, alive_at, dead_at, beat_count, schema_version, death_span, settle_span, claim_lease \
         ) VALUES (nextval('perennial.perennial_worker_id'), 9103, 'h4', 'w-dead', '\\x'::bytea, perennial.perennial_now(), perennial.perennial_now(), perennial.perennial_now(), 1, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds') \
         RETURNING worker_id",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("w_dead");

    write_test_snapshot(
        &fx,
        w_down_1,
        1,
        0,
        0,
        TelemetryState::Down,
        vec![qid],
        Vec::new(),
    )
    .await;
    write_test_snapshot(
        &fx,
        w_down_2,
        1,
        0,
        0,
        TelemetryState::Down,
        vec![qid],
        Vec::new(),
    )
    .await;
    // Older snapshot Down, newer snapshot Serving -> counts as up.
    write_test_snapshot(
        &fx,
        w_recovered,
        1,
        0,
        0,
        TelemetryState::Down,
        vec![qid],
        Vec::new(),
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    write_test_snapshot(
        &fx,
        w_recovered,
        1,
        0,
        0,
        TelemetryState::Serving,
        vec![qid],
        Vec::new(),
    )
    .await;
    // Dead worker with Down -> excluded.
    write_test_snapshot(
        &fx,
        w_dead,
        1,
        0,
        0,
        TelemetryState::Down,
        vec![qid],
        Vec::new(),
    )
    .await;

    let reading = read_fleet(&fx.core).await;
    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let text = render_fleet(&reading, &FleetErrors::default()).expect("render");
    assert!(
        text.contains("perennial_fleet_workers_telemetry_down 2\n"),
        "{text}"
    );
}

#[tokio::test]
async fn workflows_count_open_active_and_paused_rows_only() {
    use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
    };
    use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
    use perennial_core_telemetry::telemetry::labels::LiveWorkflowStatus;

    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.echo"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    // Start 2 completed runs first.
    let _c1 = h.start_graph("wf.main", 1, b"{}").await;
    let _c2 = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;

    // Now start 3 active runs and 2 paused runs.
    let _a1 = h.start_graph("wf.main", 1, b"{}").await;
    let _a2 = h.start_graph("wf.main", 1, b"{}").await;
    let _a3 = h.start_graph("wf.main", 1, b"{}").await;
    for _ in 0..2 {
        let p = h.start_graph("wf.main", 1, b"{}").await;
        h.command_applies(p, WorkflowRunCommandAction::Pause).await;
    }

    let reading = read_fleet(&h.pool).await;
    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    let wf_counts = answered(&reading.workflows);
    assert!(
        wf_counts.contains(&(LiveWorkflowStatus::Active, 3)),
        "{wf_counts:?}"
    );
    assert!(
        wf_counts.contains(&(LiveWorkflowStatus::Paused, 2)),
        "{wf_counts:?}"
    );
    assert_eq!(
        wf_counts.len(),
        2,
        "completed runs are not counted: {wf_counts:?}"
    );
    h.teardown().await;
}

/// The open waits of a graph and of a durable function count by the kind of
/// the step that waits, and a run that ended counts nowhere.
#[tokio::test]
async fn the_open_waits_count_by_kind_over_graphs_and_durable_functions() {
    use std::time::Duration;

    use perennial_core_durable::durable::{DurableBodyResult, DurableContext, DurableSleepRequest};
    use perennial_core_durable::durable_test_support::graph_harness::{
        DurableBodyFuture, GraphTestHarness, HarnessConfig,
    };
    use perennial_core_durable::durable_test_support::run_end::durable_spec;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTimerTarget,
    };
    use perennial_core_telemetry::telemetry::labels::OpenWaitKind;

    const HOUR: Duration = Duration::from_secs(3_600);

    fn sleeps_an_hour(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(HOUR)).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    }

    fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
    }

    let config = HarnessConfig::default().with_workflow(durable_spec("dur.sleeper"));
    let mut h = GraphTestHarness::new(config).await;
    let nap = |step_seq: i32, node: &str| {
        GraphNodeSpec::sleep(
            step_seq,
            node,
            GraphTimerTarget::after_duration(HOUR),
            vec![],
        )
    };
    h.register_builder("wf.main", 1, move |_| {
        Ok(GraphBlueprint {
            nodes: vec![nap(1, "first_nap"), nap(2, "second_nap")],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    let _graph = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let _sleeper = h.start_graph("dur.sleeper", 1, b"{}").await;
    let _sleeps = h.durable_turn_of("dur.sleeper", sleeps_an_hour).await;
    let _ended = h.start_graph("dur.sleeper", 1, b"{}").await;
    let _completes = h.durable_turn_of("dur.sleeper", completes).await;

    let reading = read_fleet(&h.pool).await;

    assert!(
        failed_queries(&reading).is_empty(),
        "{:?}",
        failed_queries(&reading)
    );
    assert_eq!(answered(&reading.open_waits), &[(OpenWaitKind::Sleep, 3)]);
    h.teardown().await;
}
