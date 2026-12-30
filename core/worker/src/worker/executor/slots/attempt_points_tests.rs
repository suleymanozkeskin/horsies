//! The points of one attempt around the write of its end
//! ([`WorkerTelemetry::around_end_write`]): the placement, the end that
//! reached the worker, and the settlement of the write, each counted once,
//! and nothing with telemetry off.

use std::time::Duration;

use chrono::Utc;

use super::outcome::ReadEnd;
use super::*;
use crate::worker::executor::protocol::ProcessId;
use crate::worker::telemetry::WorkerTelemetry;
use crate::worker_test_support::telemetry::WatchedTelemetry;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::registry::SampleValue;

fn task() -> ClaimedTask {
    ClaimedTask {
        task_id: uuid::Uuid::from_u128(1),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
            uuid::Uuid::from_u128(1),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        operation_chain_root: uuid::Uuid::from_u128(1),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        task_name: "demo.task".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: Utc::now(),
        claim_generation: 1,
        begun_at: Utc::now(),
        retention_class_id: 1,
        origin: 1,
        execution: ExecutionMode::Isolated,
        workflow: RunWorkflow::NotInWorkflow,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 2,
        },
        options: perennial_core_model::core::task::retry::read_stored_options(None),
        trace: perennial_core_model::events::RunTrace::NoCarrier,
        trace_id: perennial_core_model::core::trace_carrier::StoredTraceId::NoTraceId,
    }
}

fn placement_after(read: ClaimRead) -> ChildPlacement {
    ChildPlacement::Placed(Placed {
        child_pid: ProcessId::new(77).expect("a process id"),
        child_execution: ExecutionMode::Isolated,
        at: read.at + Duration::from_millis(40),
        wall: read.wall + chrono::Duration::milliseconds(40),
    })
}

fn failed_with_retry() -> ReadEnd {
    ReadEnd::Failed {
        seat_end: SeatEndCode::BodyEnded,
        exit_facts: None,
        error_code: "UNHANDLED_EXCEPTION".to_owned(),
        error_message: Some("boom".to_owned()),
        error_data: None,
        retry_delay: Some(Duration::from_secs(1)),
        retry_placement: RetryPlacement::SameClass,
    }
}

fn counts(watched: &WatchedTelemetry, metric: MetricId) -> u64 {
    watched
        .series(metric)
        .into_iter()
        .map(|(_, value)| match value {
            SampleValue::Counter(count) => count,
            SampleValue::Histogram { buckets, .. } => buckets.iter().sum(),
            SampleValue::Gauge(_) => 0,
        })
        .sum()
}

#[tokio::test]
async fn a_completed_attempt_is_placed_ended_and_recorded_once_each() {
    let watched = WatchedTelemetry::new();
    let task = task();
    let read = ClaimRead::now();
    let placement = placement_after(read);

    watched.telemetry.attempt_placed(&task, read, &placement);
    let settled = watched
        .telemetry
        .around_end_write(
            &task,
            &placement,
            ReadEnd::Completed {
                value: perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"1"),
            },
            |_read| async { Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)) },
        )
        .await;

    assert_eq!(
        settled,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed))
    );
    assert_eq!(counts(&watched, MetricId::TaskSlotWaitDuration), 1);
    assert_eq!(counts(&watched, MetricId::TaskAttempts), 1);
    assert_eq!(counts(&watched, MetricId::TaskRunDuration), 1);
    assert_eq!(counts(&watched, MetricId::TaskRecordDuration), 1);
    assert_eq!(counts(&watched, MetricId::TaskRetries), 0);
}

#[tokio::test]
async fn a_failed_attempt_that_retries_counts_its_retry_under_its_code_once() {
    let watched = WatchedTelemetry::new();
    let task = task();
    let placement = placement_after(ClaimRead::now());

    let _settled = watched
        .telemetry
        .around_end_write(&task, &placement, failed_with_retry(), |_read| async {
            Settlement::Written(WrittenEnd::RetryScheduled {
                retry_count: 1,
                next_retry_at: Utc::now(),
            })
        })
        .await;

    let retries = watched.series(MetricId::TaskRetries);
    assert_eq!(retries.len(), 1, "{retries:?}");
    assert_eq!(
        retries[0].0,
        vec![
            "(unregistered)".to_owned(),
            "(unknown)".to_owned(),
            "UNHANDLED_EXCEPTION".to_owned()
        ]
    );
    assert_eq!(retries[0].1, SampleValue::Counter(1));
}

#[tokio::test]
async fn a_task_that_reaches_no_child_is_released_once_and_not_placed_or_recorded() {
    let watched = WatchedTelemetry::new();
    let task = task();
    let read = ClaimRead::now();

    watched
        .telemetry
        .attempt_placed(&task, read, &ChildPlacement::NotPlaced);
    let _settled = watched
        .telemetry
        .around_end_write(
            &task,
            &ChildPlacement::NotPlaced,
            ReadEnd::NotDispatched(NotRunCause::PoolFailed),
            |_read| async { Settlement::Written(WrittenEnd::ClaimReleased) },
        )
        .await;

    assert_eq!(counts(&watched, MetricId::TaskClaimsReleased), 1);
    assert_eq!(counts(&watched, MetricId::TaskSlotWaitDuration), 0);
    assert_eq!(counts(&watched, MetricId::TaskAttempts), 0);
    assert_eq!(counts(&watched, MetricId::TaskRecordDuration), 0);
}

#[tokio::test]
async fn a_write_that_the_worker_could_not_finish_records_no_time_and_no_retry() {
    let watched = WatchedTelemetry::new();
    let task = task();
    let placement = placement_after(ClaimRead::now());

    let _settled = watched
        .telemetry
        .around_end_write(&task, &placement, failed_with_retry(), |_read| async {
            Settlement::LeftToRecovery
        })
        .await;

    assert_eq!(counts(&watched, MetricId::TaskAttempts), 1);
    assert_eq!(counts(&watched, MetricId::TaskRecordDuration), 0);
    assert_eq!(counts(&watched, MetricId::TaskRetries), 0);
}

#[tokio::test]
async fn with_telemetry_off_the_write_runs_and_nothing_is_counted() {
    let task = task();
    let placement = placement_after(ClaimRead::now());

    let settled = WorkerTelemetry::Off
        .around_end_write(&task, &placement, failed_with_retry(), |_read| async {
            Settlement::NotHeld
        })
        .await;

    assert_eq!(settled, Settlement::NotHeld);
}
