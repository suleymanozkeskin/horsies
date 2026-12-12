//! PostgreSQL 18.2 integration tests for 0.9.0 fleet execution-class coverage.

use crate::broker::class_coverage::StreamCoverageState;
use crate::broker::class_coverage_reads::read_class_coverage;
use crate::broker::core_rows::{ReadUnit, StatementLog};
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::task::Execution;
use crate::test_support::task_send_fixture::TaskSendFixture;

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
            "INSERT INTO horsies.horsies_worker_states ( \
                 worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
                 pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
                 seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
                 child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids, \
                 child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 tasks_without_body, hostname, profile_name \
             ) VALUES ( \
                 $1, horsies.horsies_now(), horsies.horsies_now(), NULL, NULL, \
                 9001, NULL, 0, 0, 0, \
                 $2, $3, $4, $5, \
                 0, 0, 1, 1, $6, \
                 $7, $8, $8, $8, $8, \
                 $7, 'test-worker-host', NULL \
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

    // Worker 1 serves ONLY `default` with 2 isolated seats and 0 shared_async seats.
    insert_worker_state(&client, fx.ids.worker_id, &[default_qid], 2, 0, 0, 0).await;

    let cov = read_class_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read class coverage");
    assert_eq!(cov.live_workers, 1);
    assert_eq!(cov.streams.len(), 3);

    let find = |q: &str, ex: Execution| {
        cov.streams
            .iter()
            .find(|s| s.queue == q && s.execution == ex)
            .expect("stream present")
            .coverage
    };
    assert_eq!(
        find("default", Execution::Isolated),
        StreamCoverageState::Served {
            workers: 1,
            capacity: 2,
        }
    );
    assert_eq!(
        find("default", Execution::SharedAsync),
        StreamCoverageState::Unserved
    );
    assert_eq!(
        find("capped", Execution::Isolated),
        StreamCoverageState::Unserved
    );

    // Marking worker 1 dead excludes it from live workers even though its snapshot is fresh.
    client
        .execute(
            "UPDATE horsies.horsies_workers SET dead_at = greatest(horsies.horsies_now(), alive_at) WHERE worker_id = $1",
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
