//! PostgreSQL 18.2 integration tests for fleet execution-class coverage.

use crate::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use crate::broker::class_coverage::StreamCoverageState;
use crate::broker::class_coverage_reads::{
    read_class_coverage, CLASS_COVERAGE_STMT, LIVE_SNAPSHOT_ROW_LIMIT, PENDING_STREAM_LIMIT,
};
use crate::broker::core_rows::{ReadUnit, StatementLog};
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::broker::error::BrokerError;
use crate::history::enqueue::TaskSendDue;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::registries::registration_of;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS;
use perennial_core_model::core::task::execution::ExecutionMode;
use std::time::Duration;

async fn insert_worker_state(
    client: &tokio_postgres::Client,
    worker_id: i32,
    queue_ids: &[i16],
    seats_isolated: i32,
    seats_shared_async: i32,
    seats_shared_thread: i32,
    seats_down: i32,
) {
    let empty_i32: Vec<i32> = Vec::new();
    let empty_i16: Vec<i16> = Vec::new();
    client
        .execute(
            "INSERT INTO perennial.perennial_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                 pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                 seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, \
                 child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 child_drain_started_at, child_drain_deadline, \
                 tasks_without_body, hostname, profile_name, app_databases_without_listen, \
                 app_databases_without_listen_since \
             ) VALUES ( \
                 $1, perennial.perennial_now(), perennial.perennial_now(), NULL, NULL, \
                 9001, NULL, 0, 0, 0, \
                 $2, $3, $4, $5, \
                 0, 0, 1, 1, $6, \
                 $7, $8, $8, $8, $8, \
                 '{}', '{}', \
                 $7, 'test-worker-host', NULL, '{}', '{}' \
             )",
            &[
                &worker_id,
                &seats_isolated,
                &seats_shared_async,
                &seats_shared_thread,
                &seats_down,
                &queue_ids,
                &empty_i32,
                &empty_i16,
            ],
        )
        .await
        .expect("insert worker state snapshot");
}

#[tokio::test]
async fn class_coverage_reads_typed_worker_states_and_waiting_streams() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"];

    // Send 2 waiting tasks on `default`: one Isolated (`plain_task`) and one SharedAsync (`shared_task`),
    // plus 1 Isolated task on `capped` (`capped_task`).
    for (task_name, body) in [
        ("plain_task", br#"{"m":1}"#.as_slice()),
        ("shared_task", br#"{"m":2}"#.as_slice()),
        ("capped_task", br#"{"m":3}"#.as_slice()),
    ] {
        let item = TaskSendItem::new(task_name, fx.period_14d_class, body.to_vec());
        let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            SendMode::Fresh,
        )
        .await
        .unwrap();
    }

    // Worker 1 serves ONLY `default`, with 2 isolated seats: they run its shared work too.
    insert_worker_state(&client, fx.ids.worker_id, &[default_qid], 2, 0, 0, 0).await;

    let cov = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read class coverage");
    assert_eq!(cov.live_workers, 1);
    assert_eq!(cov.streams.len(), 3);

    let find = |q: &str, ex: ExecutionMode| {
        cov.streams
            .iter()
            .find(|s| s.queue == q && s.execution == ex)
            .expect("stream present")
            .coverage
    };
    assert_eq!(
        find("default", ExecutionMode::Isolated),
        StreamCoverageState::Served {
            workers: 1,
            capacity: 2,
        }
    );
    assert_eq!(
        find("default", ExecutionMode::SharedAsync),
        StreamCoverageState::Served {
            workers: 1,
            capacity: 2,
        }
    );
    assert_eq!(
        find("capped", ExecutionMode::Isolated),
        StreamCoverageState::Unserved
    );

    // Marking worker 1 dead excludes it from live workers even though its snapshot is fresh.
    client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .unwrap();
    let after_dead = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read coverage after dead");
    assert_eq!(after_dead.live_workers, 0);
    assert!(after_dead
        .streams
        .iter()
        .all(|s| s.coverage == StreamCoverageState::Unserved));
}

#[tokio::test]
async fn a_stopped_worker_serves_nothing_although_its_snapshot_is_fresh() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    send_on_default(&fx, "plain_task", TaskSendDue::Immediate).await;
    insert_worker_state(&client, fx.ids.worker_id, &[default_qid], 2, 0, 0, 0).await;
    let before = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read coverage");
    assert_eq!(before.live_workers, 1);
    client
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .unwrap();
    let after = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read coverage after the stop");
    assert_eq!(after.live_workers, 0);
    assert!(after
        .streams
        .iter()
        .all(|s| s.coverage == StreamCoverageState::Unserved));
}

/// The seats out of service of a snapshot are of a mode with no child process
/// that serves: a worker whose shared async child was killed with its exit not
/// seen serves the isolated stream, and has no capacity for the shared one.
#[tokio::test]
async fn the_seats_out_of_service_are_of_the_mode_with_no_serving_child() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    send_on_default(&fx, "plain_task", TaskSendDue::Immediate).await;
    send_on_default(&fx, "shared_task", TaskSendDue::Immediate).await;
    insert_worker_state(&client, fx.ids.worker_id, &[default_qid], 1, 8, 0, 8).await;
    client
        .execute(
            "UPDATE perennial.perennial_worker_states \
             SET child_process_count = 2, child_pids = '{41, 42}', child_modes = '{1, 2}', \
                 child_states = '{1, 3}', child_occupants = '{0, 5}', child_stuck = '{0, 0}'",
            &[],
        )
        .await
        .expect("name the children of the snapshot");

    let coverage = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read coverage");

    let states: Vec<(ExecutionMode, StreamCoverageState)> = coverage
        .streams
        .iter()
        .map(|stream| (stream.execution, stream.coverage))
        .collect();
    assert_eq!(
        states,
        [
            (
                ExecutionMode::Isolated,
                StreamCoverageState::Served {
                    workers: 1,
                    capacity: 1,
                }
            ),
            (
                ExecutionMode::SharedAsync,
                StreamCoverageState::NoCapacity { workers: 1 }
            ),
        ]
    );
}

async fn send_on_default(fx: &TaskSendFixture, task_name: &str, due: TaskSendDue) -> uuid::Uuid {
    let item = TaskSendItem {
        due,
        ..TaskSendItem::new(task_name, fx.period_14d_class, b"{}".to_vec())
    };
    let prep = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    match sent.item {
        crate::broker::enqueue_task::SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

#[tokio::test]
async fn a_snapshot_older_than_the_live_window_serves_nothing() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    send_on_default(&fx, "plain_task", TaskSendDue::Immediate).await;
    insert_worker_state(&client, fx.ids.worker_id, &[default_qid], 2, 0, 0, 0).await;
    let gone = WORKER_STATE_LIVE_WINDOW_SECONDS as f64 + 5.0;
    client
        .execute(
            "UPDATE perennial.perennial_worker_states \
             SET snapshot_at = perennial.perennial_now() - make_interval(secs => $1::double precision)",
            &[&gone],
        )
        .await
        .expect("age the snapshot");

    let cov = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read class coverage");

    assert_eq!(cov.live_workers, 0);
    assert_eq!(cov.streams.len(), 1);
    assert_eq!(cov.streams[0].coverage, StreamCoverageState::Unserved);
}

/// A row that no worker can claim yet needs none: a delayed send is no pending
/// stream until it is due. A claimed row is none either.
#[tokio::test]
async fn a_row_that_is_not_due_and_a_claimed_row_are_not_pending() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    let async_route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 2",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);
    send_on_default(
        &fx,
        "plain_task",
        TaskSendDue::AfterDelay(Duration::from_secs(3600)),
    )
    .await;
    let claimed = send_on_default(&fx, "shared_task", TaskSendDue::Immediate).await;
    let pass = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id: async_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::SharedAsync,
            }],
            limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("claim the shared row");
    assert_eq!(pass.claimed[0].task_run_id, claimed);

    let before_the_due_time = pending_streams(&fx).await;
    let _now = fx.advance_clock(Duration::from_secs(3600)).await;
    let at_the_due_time = pending_streams(&fx).await;

    assert!(before_the_due_time.is_empty(), "{before_the_due_time:?}");
    assert_eq!(
        at_the_due_time,
        [("default".to_owned(), ExecutionMode::Isolated)]
    );
}

/// The queue and the class of each pending stream of one read.
async fn pending_streams(fx: &TaskSendFixture) -> Vec<(String, ExecutionMode)> {
    read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read class coverage")
        .streams
        .into_iter()
        .map(|stream| (stream.queue, stream.execution))
        .collect()
}

async fn coverage_of_the_one_stream(fx: &TaskSendFixture) -> StreamCoverageState {
    let read = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read class coverage");
    let [stream] = read.streams.as_slice() else {
        panic!("one pending stream, not {:?}", read.streams);
    };
    stream.coverage
}

/// A worker with a drain request claims nothing more: it serves no stream,
/// although it is live and its snapshot is fresh.
#[tokio::test]
async fn a_worker_with_a_drain_request_serves_nothing() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    send_on_default(&fx, "plain_task", TaskSendDue::Immediate).await;
    insert_worker_state(&client, fx.ids.worker_id, &[default_qid], 2, 0, 0, 0).await;

    let before = coverage_of_the_one_stream(&fx).await;
    let requested = client
        .execute(
            "UPDATE perennial.perennial_workers \
             SET drain_requested_at = perennial.perennial_now(), drain_command_id = gen_random_uuid() \
             WHERE worker_id = $1",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("request a drain");
    let after = coverage_of_the_one_stream(&fx).await;

    assert_eq!(requested, 1);
    assert_eq!(
        before,
        StreamCoverageState::Served {
            workers: 1,
            capacity: 2,
        }
    );
    assert_eq!(after, StreamCoverageState::Unserved);
}

/// Stores `count` snapshots of the fixture worker, one millisecond apart, before
/// its oldest stored snapshot, or before now when it has none: all inside the live
/// window, and no two at the same time.
async fn insert_older_snapshots(client: &tokio_postgres::Client, worker_id: i32, count: i64) {
    client
        .execute(
            "INSERT INTO perennial.perennial_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, pid, attempts_running, attempts_claimed, \
                 wake_ups_running, seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, \
                 queue_ids, child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 child_drain_started_at, child_drain_deadline, tasks_without_body, hostname, app_databases_without_listen, \
                 app_databases_without_listen_since \
             ) SELECT $1, oldest.snapshot_at - g * interval '1 millisecond', perennial.perennial_now(), 9001, \
                 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 1, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', \
                 'h', '{}', '{}' \
               FROM (SELECT coalesce(min(s.snapshot_at), perennial.perennial_now()) AS snapshot_at \
                     FROM perennial.perennial_worker_states s WHERE s.worker_id = $1) AS oldest \
               CROSS JOIN generate_series(1, $2::bigint) AS g",
            &[&worker_id, &count],
        )
        .await
        .expect("insert snapshots");
}

#[tokio::test]
async fn the_snapshot_bound_refuses_one_row_past_it() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    insert_older_snapshots(&client, fx.ids.worker_id, LIVE_SNAPSHOT_ROW_LIMIT as i64).await;

    let at_bound = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("a read at the bound answers");
    assert_eq!(at_bound.live_workers, 1);

    insert_older_snapshots(&client, fx.ids.worker_id, 1).await;
    let past = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect_err("a read past the bound is refused");
    match past {
        BrokerError::ReadContract(breach) => {
            let reason = breach.to_string();
            assert!(
                reason.contains(&format!("bound of {LIVE_SNAPSHOT_ROW_LIMIT}")),
                "{reason}"
            );
        }
        other => panic!("expected the read contract refusal, got {other:?}"),
    }
}

/// Stores one waiting entry on each of `queues` queues and each of the three
/// classes, with no send: the stream read decides on the route and the
/// waiting state only.
async fn insert_waiting_streams(
    client: &tokio_postgres::Client,
    queues: i32,
    task_name_id: i32,
    retention_class_id: i16,
) {
    client
        .batch_execute(
            "INSERT INTO perennial.perennial_queues (queue_id, priority, permit_cap_kind, name) \
             SELECT 1000 + g, 50, 1, 'bulk_' || g FROM generate_series(1, 1000) g",
        )
        .await
        .expect("insert queues");
    client
        .execute(
            "INSERT INTO perennial.perennial_claim_routes (route_id, queue_id, kind, execution_mode) \
             SELECT 100000 + g * 3 + m, 1000 + g, 1, m \
             FROM generate_series(1, $1::int) g, generate_series(1, 3) m",
            &[&queues],
        )
        .await
        .expect("insert routes");
    client
        .execute(
            "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
             SELECT 100000 + g * 3 + m, 50 \
             FROM generate_series(1, $1::int) g, generate_series(1, 3) m",
            &[&queues],
        )
        .await
        .expect("insert the priorities of the routes");
    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
                 origin, suspect_count, retention_class_id \
             ) SELECT gen_random_uuid(), perennial.perennial_now(), 100000 + g * 3 + m, $2, 50, 1, 1, 0, \
                 1, 0, $3 \
               FROM generate_series(1, $1::int) g, generate_series(1, 3) m",
            &[&queues, &task_name_id, &retention_class_id],
        )
        .await
        .expect("insert waiting entries");
}

#[tokio::test]
async fn the_stream_bound_refuses_one_stream_past_it() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let task_name_id: i32 = client
        .query_one(
            "SELECT task_name_id FROM perennial.perennial_task_names WHERE name = 'plain_task'",
            &[],
        )
        .await
        .expect("task name id")
        .get(0);
    let queues = (PENDING_STREAM_LIMIT / 3) as i32;
    insert_waiting_streams(&client, queues, task_name_id, fx.period_14d_class).await;

    let at_bound = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("a read at the bound answers");
    assert_eq!(at_bound.streams.len(), PENDING_STREAM_LIMIT);

    send_on_default(&fx, "plain_task", TaskSendDue::Immediate).await;
    let past = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect_err("a read past the bound is refused");
    match past {
        BrokerError::ReadContract(breach) => {
            let reason = breach.to_string();
            assert!(
                reason.contains(&format!("bound of {PENDING_STREAM_LIMIT}")),
                "{reason}"
            );
        }
        other => panic!("expected the read contract refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn a_stored_class_outside_the_check_refuses_the_read() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    send_on_default(&fx, "plain_task", TaskSendDue::Immediate).await;
    crate::test_support::broken_rows::lift_checks(
        &client,
        "perennial_claim_routes",
        &["perennial_claim_routes_mode_known"],
    )
    .await;
    client
        .batch_execute(
            "UPDATE perennial.perennial_claim_routes SET execution_mode = 9 WHERE route_id IN \
                 (SELECT route_id FROM perennial.perennial_attempt_queue)",
        )
        .await
        .expect("store a class outside the check");

    let refused = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect_err("a class outside the enum is refused");

    match refused {
        BrokerError::ReadContract(breach) => {
            let reason = breach.to_string();
            assert!(reason.contains("has the execution mode 9"), "{reason}");
        }
        other => panic!("expected the read contract refusal, got {other:?}"),
    }
}

/// With 20,000 waiting entries over the routes of the fixture, the planner
/// picks the claim index for the stream part on its own and reads no entry
/// by a sequential scan.
#[tokio::test]
async fn the_stream_part_probes_the_pending_class_index() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let task_name_id: i32 = client
        .query_one(
            "SELECT task_name_id FROM perennial.perennial_task_names WHERE name = 'plain_task'",
            &[],
        )
        .await
        .expect("task name id")
        .get(0);
    client
        .execute(
            "INSERT INTO perennial.perennial_attempt_queue ( \
                 task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, \
                 origin, suspect_count, retention_class_id \
             ) SELECT gen_random_uuid(), perennial.perennial_now() - g * interval '1 millisecond', \
                 r.route_id, $1, 1 + (g % 100)::int, 1, 1, 0, 1, 0, $2 \
               FROM generate_series(1, 20000) g \
               JOIN (SELECT route_id, row_number() OVER (ORDER BY route_id) - 1 AS n \
                     FROM perennial.perennial_claim_routes WHERE kind = 1) r ON r.n = g % 9",
            &[&task_name_id, &fx.period_14d_class],
        )
        .await
        .expect("seed the waiting entries");
    client
        .batch_execute("ANALYZE perennial.perennial_attempt_queue")
        .await
        .expect("analyze");

    let literal = CLASS_COVERAGE_STMT
        .sql()
        .replace("$1", &WORKER_STATE_LIVE_WINDOW_SECONDS.to_string())
        .replace("$2", "20001")
        .replace("$3", "3001");
    let plan_text: String = client
        .query(&format!("EXPLAIN {literal}"), &[])
        .await
        .expect("explain the class read")
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");

    assert!(
        plan_text.contains("perennial_attempt_queue_claim"),
        "{plan_text}"
    );
    assert!(
        !plan_text.contains("Seq Scan on perennial_attempt_queue"),
        "{plan_text}"
    );
}
