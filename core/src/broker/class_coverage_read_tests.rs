//! PostgreSQL 18.2 integration tests for 0.9.0 fleet execution-class coverage,
//! execution-class reports, and retention-class partition-range coverage.

use std::time::Duration;

use crate::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use crate::broker::class_coverage::{PartitionRangeState, StreamCoverageState, StreamWait};
use crate::broker::class_coverage_reads::{
    read_class_coverage, read_class_report, read_partition_range_coverage,
};
use crate::broker::core_rows::{ReadUnit, StatementLog};
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::broker::registries::ExecutionMode;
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
                 child_process_count, tasks_without_body_count, telemetry_state, queue_ids, \
                 child_pids, child_modes, child_states, child_occupants, child_stuck, \
                 tasks_without_body, hostname, profile_name \
             ) VALUES ( \
                 $1, horsies.horsies_now(), horsies.horsies_now(), NULL, NULL, \
                 9001, NULL, 0, 0, 0, \
                 $2, $3, $4, $5, \
                 0, 0, 1, $6, \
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
async fn class_coverage_and_report_read_typed_worker_states_and_waiting_streams() {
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

    // Claim the isolated task on `default` and read the detailed report -> in_flight = 1, free = 1.
    let default_iso_route: i32 = client
        .query_one(
            "SELECT route_id FROM horsies.horsies_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);
    let claimed = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![ClaimRouteInput {
                route_id: default_iso_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: 1,
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
        },
    )
    .await
    .unwrap();
    assert_eq!(claimed.claimed.len(), 1);

    // Send another isolated task on `default` so the stream still appears in report.
    let item2 = TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"m":4}"#.to_vec());
    let prep2 = prepare_task_send(&item2, &PrepareSendConfig::default()).unwrap();
    let _ = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep2,
        SendMode::Fresh,
    )
    .await
    .unwrap();

    let report = read_class_report(&fx.core, StatementLog::Off, ReadUnit::Reaper)
        .await
        .expect("read class report");
    assert_eq!(report.workers.len(), 1);
    assert_eq!(report.workers[0].budgets.len(), 1);
    assert_eq!(report.workers[0].budgets[0].in_flight, 1);
    assert_eq!(report.workers[0].budgets[0].free(), 1);
    let def_stream = report
        .streams
        .iter()
        .find(|s| s.queue == "default" && s.execution == Execution::Isolated)
        .expect("default isolated stream");
    assert!(matches!(def_stream.wait, StreamWait::Due { .. }));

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

#[tokio::test]
async fn partition_range_coverage_reads_horsies_partition_ranges_for_all_classes() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;

    let cov = read_partition_range_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("read partition range coverage");

    // Fixture registers 14d period, 30d period, and forever task classes.
    assert_eq!(cov.classes.len(), 3);

    let c14 = cov
        .classes
        .iter()
        .find(|c| c.retention_class_id == fx.period_14d_class)
        .expect("14d class present");
    assert_eq!(c14.kind, 1);
    assert!(c14.open_ranges >= 1, "period class must have open ranges");
    assert_eq!(c14.pinned_ranges, 0);

    let c_forever = cov
        .classes
        .iter()
        .find(|c| c.retention_class_id == fx.forever_class)
        .expect("forever class present");
    assert_eq!(c_forever.kind, 2);
    assert!(c_forever.ranges.is_empty());

    // Seal one open range of c14 into pinned state (state = 5, purged_at set) and re-read.
    let target_range_id = c14.ranges[0].range_id;
    client
        .execute(
            "UPDATE horsies.horsies_partition_ranges \
             SET state = 5, purged_at = horsies.horsies_now() \
             WHERE range_id = $1",
            &[&target_range_id],
        )
        .await
        .unwrap();

    let cov2 = read_partition_range_coverage(&fx.core, StatementLog::Off, ReadUnit::Caller)
        .await
        .expect("re-read partition range coverage");
    let c14_after = cov2
        .classes
        .iter()
        .find(|c| c.retention_class_id == fx.period_14d_class)
        .unwrap();
    assert_eq!(c14_after.pinned_ranges, 1);
    assert_eq!(
        c14_after
            .ranges
            .iter()
            .find(|r| r.range_id == target_range_id)
            .unwrap()
            .state,
        PartitionRangeState::Pinned
    );
}
