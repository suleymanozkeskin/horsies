//! The load of a worker over time: which snapshots a window holds, what a
//! bucket gives, and that a long window reads its index.

use chrono::TimeDelta;

use super::worker_load::{read_worker_load, LoadWindow, LOAD_BUCKETS, READ_WORKER_LOAD};
use crate::broker::core_rows::StatementLog;
use crate::test_support::task_send_fixture::TaskSendFixture;

/// One snapshot: its age, and its numbers.
#[derive(Clone, Copy)]
struct Snapshot {
    age_seconds: f64,
    attempts_running: i32,
    wake_ups_running: i32,
    attempts_claimed: i32,
    memory_bytes: Option<i64>,
    children_cpu_millicores: Option<i32>,
}

const IDLE: Snapshot = Snapshot {
    age_seconds: 0.0,
    attempts_running: 0,
    wake_ups_running: 0,
    attempts_claimed: 0,
    memory_bytes: None,
    children_cpu_millicores: None,
};

/// Writes `snapshots` for the worker `worker_id`, which declares 2 isolated, 8
/// shared async and 4 shared thread seats, 1 of them down.
async fn insert_snapshots(client: &tokio_postgres::Client, worker_id: i32, snapshots: &[Snapshot]) {
    for snapshot in snapshots {
        client
            .execute(
                "INSERT INTO perennial.perennial_worker_states ( \
                     worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                     pid, cpu_millicores, children_cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                     seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                     child_process_count, tasks_without_body_count, telemetry_state, \
                     handler_child_state, queue_ids, child_pids, child_modes, child_states, \
                     child_occupants, child_stuck, child_drain_started_at, child_drain_deadline, \
                     tasks_without_body, hostname, profile_name, app_databases_without_listen, \
                 app_databases_without_listen_since \
                 ) VALUES ( \
                     $1, perennial.perennial_now() - make_interval(secs => $2), \
                     perennial.perennial_now() - interval '30 days', $6, NULL, \
                     9001, NULL, $7, $3, $5, $4, 2, 8, 4, 1, 0, 0, 1, 1, '{}', '{}', '{}', '{}', \
                     '{}', '{}', '{}', '{}', '{}', 'test-worker-host', NULL, '{}', '{}' \
                 )",
                &[
                    &worker_id,
                    &snapshot.age_seconds,
                    &snapshot.attempts_running,
                    &snapshot.wake_ups_running,
                    &snapshot.attempts_claimed,
                    &snapshot.memory_bytes,
                    &snapshot.children_cpu_millicores,
                ],
            )
            .await
            .expect("insert a snapshot");
    }
}

#[tokio::test]
async fn a_bucket_gives_the_most_of_each_number_and_the_mean_of_the_busy_seats() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    // Two snapshots in one bucket of 15 s (from 30 s to 15 s ago), one a minute
    // earlier. The read may come up to 10 s after the first insert.
    insert_snapshots(
        &client,
        fx.ids.worker_id,
        &[
            Snapshot {
                age_seconds: 20.0,
                attempts_running: 3,
                wake_ups_running: 2,
                attempts_claimed: 1,
                memory_bytes: Some(700),
                children_cpu_millicores: Some(1_200),
            },
            Snapshot {
                age_seconds: 16.0,
                attempts_running: 1,
                wake_ups_running: 1,
                attempts_claimed: 4,
                children_cpu_millicores: Some(1_900),
                ..IDLE
            },
            Snapshot {
                age_seconds: 76.0,
                ..IDLE
            },
        ],
    )
    .await;

    let load = read_worker_load(
        &fx.core,
        StatementLog::Off,
        fx.ids.worker_id,
        LoadWindow::Hour,
    )
    .await
    .expect("the load reads");

    assert_eq!(load.until - load.from, LoadWindow::Hour.length());
    let [idle, busy] = load.points.as_slice() else {
        panic!("two buckets have a snapshot: {:?}", load.points);
    };
    assert_eq!((idle.seats_busy, idle.memory_bytes), (0, None));
    assert_eq!((busy.seats, busy.seats_down), (14, 1));
    assert_eq!((busy.seats_busy, busy.seats_busy_mean), (5, 3.5));
    assert_eq!((busy.attempts_claimed, busy.memory_bytes), (4, Some(700)));
    assert_eq!(
        (busy.cpu_millicores, busy.children_cpu_millicores),
        (None, Some(1_900))
    );
    let age = load.until - busy.from;
    assert!(
        age > TimeDelta::seconds(15) && age <= TimeDelta::seconds(31),
        "the bucket starts at its own time: {age}"
    );
}

#[tokio::test]
async fn a_window_holds_its_own_snapshots_of_its_own_worker() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let day = 86_400.0;
    // No two of them share a bucket of any window.
    let ages = [
        10.0,
        3_000.0,
        6_000.0,
        0.9 * day,
        1.1 * day,
        6.9 * day,
        7.1 * day,
    ];
    let snapshots = ages.map(|age_seconds| Snapshot {
        age_seconds,
        ..IDLE
    });
    insert_snapshots(&client, fx.ids.worker_id, &snapshots).await;
    let mut counts = Vec::new();
    for window in LoadWindow::ALL {
        let load = read_worker_load(&fx.core, StatementLog::Off, fx.ids.worker_id, window)
            .await
            .expect("the load reads");
        assert!(load
            .points
            .windows(2)
            .all(|pair| pair[1].from - pair[0].from >= window.bucket()));
        assert_eq!(window.bucket() * LOAD_BUCKETS, window.length());
        counts.push(load.points.len());
    }
    assert_eq!(counts, [2, 4, 6], "an hour, a day and a week");

    let unknown = read_worker_load(&fx.core, StatementLog::Off, 9_999_999, LoadWindow::Week)
        .await
        .expect("the load of a worker that is not known reads");
    assert!(unknown.points.is_empty());
}

/// A week of snapshots of one worker beside those of two others: at most one
/// point for each bucket, and the read goes through the index of the worker.
#[tokio::test]
async fn a_week_of_snapshots_gives_one_point_for_each_bucket_by_the_index() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let worker = fx.ids.worker_id;
    client
        .execute(
            "INSERT INTO perennial.perennial_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                 pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                 seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, \
                 handler_child_state, queue_ids, child_pids, child_modes, child_states, \
                 child_occupants, child_stuck, child_drain_started_at, child_drain_deadline, \
                 tasks_without_body, hostname, profile_name, app_databases_without_listen, \
                 app_databases_without_listen_since \
             ) \
             SELECT w, perennial.perennial_now() - g * interval '1 minute', \
                    perennial.perennial_now() - interval '30 days', 1000 + g, NULL, 9001, 500, \
                    g % 7, 0, 0, 7, 0, 0, 0, 0, 0, 1, 1, '{}', '{}', '{}', '{}', '{}', '{}', \
                    '{}', '{}', '{}', 'test-worker-host', NULL, '{}', '{}' \
             FROM generate_series(1, 10079) g, unnest(ARRAY[$1, $1 + 1, $1 + 2]) w",
            &[&worker],
        )
        .await
        .expect("insert a week of snapshots");
    client
        .batch_execute("VACUUM ANALYZE perennial.perennial_worker_states")
        .await
        .expect("analyze the snapshots");

    let load = read_worker_load(&fx.core, StatementLog::Off, worker, LoadWindow::Week)
        .await
        .expect("the load reads");

    assert_eq!(
        load.points.len(),
        usize::try_from(LOAD_BUCKETS).expect("a count")
    );
    assert!(load.points.iter().all(|point| point.seats_busy == 6));

    let plan: Vec<String> = client
        .query(
            &format!(
                "EXPLAIN {}",
                READ_WORKER_LOAD
                    .sql()
                    .replace("$1", &worker.to_string())
                    .replace("$2", &LoadWindow::Hour.length().num_seconds().to_string())
                    .replace("$3", &LOAD_BUCKETS.to_string())
            ),
            &[],
        )
        .await
        .expect("explain the read")
        .iter()
        .map(|row| row.get(0))
        .collect();
    let plan = plan.join("\n");
    assert!(
        plan.contains("perennial_worker_states_identity")
            && !plan.contains("Seq Scan on perennial_worker_states"),
        "{plan}"
    );
}
