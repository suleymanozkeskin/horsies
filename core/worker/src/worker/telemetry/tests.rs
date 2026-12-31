//! The telemetry value of a worker: the drops of the event queue at its
//! bound and at a gone reader, the order of the queue, no event built
//! without a handler child, and the metrics of each point.

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::Arc;

use chrono::Utc;
use tokio::time::Instant;

use super::end_points::EndNoted;
use super::points::QueueWaitFacts;
use super::*;
use crate::worker_test_support::notices::{numbered_notice, numbers_of_encoded};
use crate::worker_test_support::telemetry::{counted_series_of, worker_registry, WatchedTelemetry};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::bounded_values::BoundedText;
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::events::{
    AnyEvent, FeedEventNotice, FeedNotice, IncidentModeNotice, IncidentSuspectsNotice,
    OptionalCount, SuspectGroupList, SuspectGroupNotice, SuspectRunIds,
};
use perennial_core_telemetry::telemetry::registry::SampleValue;

fn capacity(events: usize) -> NonZeroUsize {
    NonZeroUsize::new(events).unwrap()
}

#[tokio::test]
async fn an_offer_to_a_full_queue_drops_the_event_and_counts_queue_full() {
    let registry = worker_registry();
    let (on, mut queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        capacity(2),
        EVENT_QUEUE_BYTE_BOUND,
        SentEventTypes::all(),
    )
    .expect("the telemetry of a worker registry");

    let emitted: Vec<Emitted> = (0..3)
        .map(|slot| on.emit(|| numbered_notice(slot)))
        .collect();

    assert_eq!(
        emitted,
        vec![
            Emitted::Offered(Offer::Queued),
            Emitted::Offered(Offer::Queued),
            Emitted::Offered(Offer::Dropped(EventDropCause::QueueFull)),
        ]
    );
    assert_eq!(
        counted_series_of(&registry, MetricId::EventsDropped),
        vec![(vec!["queue_full".to_owned()], SampleValue::Counter(1))]
    );
    match queue.next_batch(capacity(8)).await {
        EventBatch::Events(events) => assert_eq!(numbers_of_encoded(&events), vec![0, 1]),
        EventBatch::LinkClosed => panic!("the queue holds two events"),
    }
}

#[tokio::test]
async fn an_offer_after_the_reader_is_gone_drops_the_event_and_counts_child_down() {
    let registry = worker_registry();
    let (on, queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        capacity(2),
        EVENT_QUEUE_BYTE_BOUND,
        SentEventTypes::all(),
    )
    .expect("the telemetry of a worker registry");
    drop(queue);

    let emitted = on.emit(|| numbered_notice(0));

    assert_eq!(
        emitted,
        Emitted::Offered(Offer::Dropped(EventDropCause::ChildDown))
    );
    assert_eq!(
        counted_series_of(&registry, MetricId::EventsDropped),
        vec![(vec!["child_down".to_owned()], SampleValue::Counter(1))]
    );
}

#[tokio::test]
async fn the_queue_ends_after_the_link_is_gone_and_its_events_are_read() {
    let (on, mut queue) = TelemetryOn::with_event_queue(
        worker_registry(),
        capacity(4),
        EVENT_QUEUE_BYTE_BOUND,
        SentEventTypes::all(),
    )
    .expect("the telemetry of a worker registry");
    let _first = on.emit(|| numbered_notice(0));
    drop(on);

    let first = queue.next_batch(capacity(4)).await;
    let second = queue.next_batch(capacity(4)).await;

    assert!(
        matches!(&first, EventBatch::Events(events) if events.len() == 1),
        "{first:?}"
    );
    assert!(matches!(second, EventBatch::LinkClosed), "{second:?}");
}

/// The worker sends its handler child only the event types that the child
/// takes: an event of a type that no handler takes is not built and not
/// counted as a drop.
#[test]
fn an_event_of_a_type_that_the_child_does_not_take_is_not_built() {
    let registry = worker_registry();
    let (on, mut queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        capacity(4),
        EVENT_QUEUE_BYTE_BOUND,
        SentEventTypes::of([]),
    )
    .expect("the telemetry of a worker registry");
    let built = Cell::new(false);

    let not_sent = on.emit(|| {
        built.set(true);
        numbered_notice(0)
    });

    assert_eq!(not_sent, Emitted::TypeNotSent);
    assert!(!built.get());
    assert!(queue.take_waiting(capacity(8)).is_empty());
    assert!(counted_series_of(&registry, MetricId::EventsDropped).is_empty());
}

/// A set of types holds each type that it was given, and no other.
#[test]
fn a_set_of_sent_types_holds_exactly_its_types() {
    let sent = SentEventTypes::of([EventTypeName::FeedNotice, EventTypeName::FeedNotice]);
    let none = SentEventTypes::of([]);

    let held: Vec<EventTypeName> = EventTypeName::ALL
        .iter()
        .copied()
        .filter(|name| sent.sends(*name))
        .collect();

    assert_eq!(held, vec![EventTypeName::FeedNotice]);
    assert!(EventTypeName::ALL.iter().all(|name| !none.sends(*name)));
    assert!(EventTypeName::ALL
        .iter()
        .all(|name| SentEventTypes::all().sends(*name)));
}

#[test]
fn with_no_handler_child_a_point_builds_no_event() {
    let registry = worker_registry();
    let on = TelemetryOn::metrics_only(Arc::clone(&registry))
        .expect("the telemetry of a worker registry");
    let built = Cell::new(false);

    let emitted = on.emit(|| {
        built.set(true);
        numbered_notice(0)
    });

    assert_eq!(emitted, Emitted::NotBuilt);
    assert!(!built.get());
    assert!(counted_series_of(&registry, MetricId::EventsDropped).is_empty());
}

// ---------------------------------------------------------------------------
// The points
// ---------------------------------------------------------------------------

use std::time::Duration;

use crate::worker::executor::protocol::ProcessId;
use crate::worker::executor::protocol::RunWorkflow;
use crate::worker::executor::slots::outcome::ReadEnd;
use crate::worker::executor::slots::{
    ChildPlacement, ClaimRead, ClaimedTask, NotRunCause, Placed, RetryFacts, RetryPlacement,
    Settlement, TerminalState, WakeUpEnd, WrittenEnd,
};
use crate::worker::recovery::ReaperPassReport;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::core::config::ByteSize;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_telemetry::telemetry::labels::{
    ClaimPassResult, ClaimReleaseReason, RelaySource, ResendCause,
};

/// A plain task of `execution` at attempt 3, on queue `default`.
fn claimed_task(execution: ExecutionMode) -> ClaimedTask {
    ClaimedTask {
        task_id: uuid::Uuid::from_u128(7),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
            uuid::Uuid::from_u128(7),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        operation_chain_root: uuid::Uuid::from_u128(7),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        task_name: "app.tasks.send_email".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: Utc::now(),
        claim_generation: 1,
        begun_at: Utc::now(),
        retention_class_id: 1,
        origin: 1,
        execution,
        workflow: RunWorkflow::NotInWorkflow,
        retry: RetryFacts {
            retry_count: 2,
            max_retries: 3,
        },
        options: perennial_core_model::core::task::retry::read_stored_options(None),
        trace: perennial_core_model::events::RunTrace::NoCarrier,
        trace_id: perennial_core_model::core::trace_carrier::StoredTraceId::NoTraceId,
    }
}

/// A begun wake-up of the workflow `workflow_name` on a route of `mode`.
fn begun_wake_up(
    workflow_name: &str,
    mode: perennial_core_model::core::task::execution::ExecutionMode,
) -> crate::worker::claim_pass::PreparedBegunWakeUp {
    use perennial_core_model::catalog::WorkflowRunState;
    use perennial_core_model::core::declarations::WorkflowForm;
    crate::worker::claim_pass::PreparedBegunWakeUp {
        workflow_run_id: uuid::Uuid::from_u128(1),
        worker_id: 1,
        claim_generation: 1,
        retention_class_id: 1,
        route_id: 1,
        queue_id: 1,
        execution_mode: mode,
        workflow_version_id: 1,
        pending_version_id: None,
        workflow_name: workflow_name.to_owned(),
        workflow_version: 1,
        form: WorkflowForm::Graph,
        run_state: WorkflowRunState::Active,
        priority: 50,
        claimed_at: Utc::now(),
        began_at: Utc::now(),
        wake_up_placement: 1,
        wake_up_crash_count: 0,
        wake_up_suspect_count: 0,
        deadline: None,
        end_window_ends_at: None,
        had_older_running_defect: false,
        run_trace_id: uuid::Uuid::from_u128(1),
        run_span_id: 1,
        wake_up_span_id: 2,
    }
}

/// A placement of a task on an isolated child, `after` after `read`.
fn placed_after(read: ClaimRead, after: Duration) -> Placed {
    Placed {
        child_pid: ProcessId::new(4242).unwrap(),
        child_execution: ExecutionMode::Isolated,
        at: read.at + after,
        wall: read.wall + chrono::Duration::from_std(after).unwrap(),
    }
}

/// A watched telemetry value whose registry declares the queue `default`,
/// the task `app.tasks.send_email` and the custom code `RATE_LIMITED`.
fn declaring_telemetry() -> WatchedTelemetry {
    use perennial_core_model::core::task::DeclaredErrorCodes;
    use perennial_core_telemetry::telemetry::declared::{DeclaredNames, ErrorCodeValues};
    use perennial_core_telemetry::telemetry::registry::{
        ProcessFacts, RegistryLabels, WorkerFacts,
    };
    let declared = DeclaredErrorCodes::parse(["RATE_LIMITED"]).unwrap();
    let registry = Registry::for_worker(RegistryLabels {
        tasks: DeclaredNames::new(["app.tasks.send_email"]).declared,
        queues: DeclaredNames::new(["default"]).declared,
        workflows: DeclaredNames::new(["wf.orders"]).declared,
        schedules: DeclaredNames::new(["nightly"]).declared,
        error_codes: ErrorCodeValues::new([&declared]).declared,
        process: ProcessFacts::Worker(WorkerFacts {
            version: "0.9.0".to_owned(),
            profile: "default".to_owned(),
            worker_id: "worker-1".to_owned(),
        }),
    })
    .unwrap();
    WatchedTelemetry::with(Arc::new(registry))
}

fn failed_end(seat_end: SeatEndCode, code: &str) -> ReadEnd {
    ReadEnd::Failed {
        seat_end,
        exit_facts: None,
        error_code: code.to_owned(),
        error_message: Some("text".to_owned()),
        error_data: None,
        retry_delay: None,
        retry_placement: RetryPlacement::SameClass,
    }
}

/// The series of the counter `metric` that counted something, with their
/// counts.
fn counter_of(watched: &WatchedTelemetry, metric: MetricId) -> Vec<(Vec<String>, u64)> {
    watched
        .counted_series(metric)
        .into_iter()
        .map(|(labels, value)| match value {
            SampleValue::Counter(count) => (labels, count),
            other => panic!("{metric:?} is a counter, got {other:?}"),
        })
        .collect()
}

fn texts(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn a_placed_task_gives_one_slot_wait_and_a_task_that_no_child_took_gives_none() {
    let watched = WatchedTelemetry::new();
    let task = claimed_task(ExecutionMode::SharedAsync);
    let read = ClaimRead::now();
    let placed = placed_after(read, Duration::from_secs(1));

    watched
        .telemetry
        .attempt_placed(&task, read, &ChildPlacement::Placed(placed));
    watched
        .telemetry
        .attempt_placed(&task, read, &ChildPlacement::NotPlaced);
    WorkerTelemetry::Off.attempt_placed(&task, read, &ChildPlacement::Placed(placed));

    match watched.series(MetricId::TaskSlotWaitDuration).as_slice() {
        [(labels, SampleValue::Histogram { buckets, .. })] => {
            assert_eq!(labels, &texts(&["SHARED_ASYNC"]));
            assert_eq!(buckets.iter().sum::<u64>(), 1);
        }
        other => panic!("one slot wait series, not {other:?}"),
    }
}

#[test]
fn a_claimed_row_gives_its_queue_wait_and_a_due_time_after_the_claim_gives_no_wait() {
    let watched = WatchedTelemetry::new();
    let now = Utc::now();
    let facts = |due_at| QueueWaitFacts {
        queue_name: "default",
        execution: ExecutionMode::Isolated,
        due_at,
        claimed_at: now,
    };

    watched
        .telemetry
        .claimed(&facts(now - chrono::Duration::seconds(3)));
    watched
        .telemetry
        .claimed(&facts(now + chrono::Duration::seconds(3)));
    WorkerTelemetry::Off.claimed(&facts(now));

    match watched.series(MetricId::TaskQueueDuration).as_slice() {
        [(
            labels,
            SampleValue::Histogram {
                buckets,
                sum_micros,
                ..
            },
        )] => {
            assert_eq!(labels, &texts(&["(unknown)", "ISOLATED"]));
            assert_eq!(buckets.iter().sum::<u64>(), 2);
            assert_eq!(*sum_micros, 3_000_000);
        }
        other => panic!("one queue wait series, not {other:?}"),
    }
}

#[test]
fn a_release_and_a_claim_pass_count_by_their_reason_and_result() {
    let watched = WatchedTelemetry::new();
    watched.telemetry.released(ClaimReleaseReason::QueueFull);
    watched.telemetry.released(ClaimReleaseReason::QueueFull);
    watched.telemetry.released(ClaimReleaseReason::PoolStopping);
    WorkerTelemetry::Off.released(ClaimReleaseReason::NoBody);
    watched.telemetry.claim_pass(ClaimPassResult::Empty);
    WorkerTelemetry::Off.claim_pass(ClaimPassResult::Empty);

    assert_eq!(
        counter_of(&watched, MetricId::TaskClaimsReleased),
        vec![(texts(&["pool_stopping"]), 1), (texts(&["queue_full"]), 2)]
    );
    assert_eq!(
        counter_of(&watched, MetricId::ClaimPasses),
        vec![(texts(&["empty"]), 1)]
    );
}

#[test]
fn a_refused_begin_counts_under_its_sqlstate_and_an_unlisted_one_under_other() {
    let watched = WatchedTelemetry::new();
    watched.telemetry.begins_refused("42501", 3);
    watched.telemetry.begins_refused("42501", 1);
    watched.telemetry.begins_refused("0A000", 2);
    WorkerTelemetry::Off.begins_refused("42501", 1);

    assert_eq!(
        counter_of(&watched, MetricId::TaskBeginsRefused),
        vec![(texts(&["42501"]), 4), (texts(&["other"]), 2)]
    );
}

#[test]
fn a_dropped_claim_counts_under_its_cause_in_the_claims_released_metric() {
    use crate::worker::claim_pass::DroppedClaimCause;
    let watched = WatchedTelemetry::new();
    watched
        .telemetry
        .claim_dropped(DroppedClaimCause::SourceStateConflict);
    watched
        .telemetry
        .claim_dropped(DroppedClaimCause::TaskAbsent);
    watched
        .telemetry
        .claim_dropped(DroppedClaimCause::TaskAbsent);
    WorkerTelemetry::Off.claim_dropped(DroppedClaimCause::TaskAbsent);

    assert_eq!(
        counter_of(&watched, MetricId::TaskClaimsReleased),
        vec![
            (texts(&["source_state_conflict"]), 1),
            (texts(&["task_absent"]), 2)
        ]
    );
}

#[test]
fn each_end_of_a_run_counts_one_attempt_with_its_outcome_and_its_error_code() {
    let watched = declaring_telemetry();
    let task = claimed_task(ExecutionMode::Isolated);
    let read = ClaimRead::now();
    let placement = ChildPlacement::Placed(placed_after(read, Duration::ZERO));
    let ends = [
        ReadEnd::Completed {
            value: perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"1"),
        },
        failed_end(SeatEndCode::BodyEnded, "RATE_LIMITED"),
        failed_end(SeatEndCode::BodyEnded, "NOT_DECLARED"),
        failed_end(
            SeatEndCode::TimeLimitAloneInOwnCode,
            BuiltInCode::TaskTimeout.as_str(),
        ),
        failed_end(
            SeatEndCode::WorkerLost,
            BuiltInCode::AttemptLostWithWorker.as_str(),
        ),
        failed_end(SeatEndCode::StoppedAtStopRequest, "TASK_CANCELLED"),
        ReadEnd::Cancelled,
    ];

    for end in &ends {
        let noted = watched.telemetry.attempt_ended(&task, &placement, end);
        assert!(matches!(noted, EndNoted::Seen { .. }), "{end:?}");
    }

    assert_eq!(
        counter_of(&watched, MetricId::TaskAttempts),
        vec![
            (
                texts(&["app.tasks.send_email", "ISOLATED", "CANCELLED", ""]),
                2
            ),
            (
                texts(&["app.tasks.send_email", "ISOLATED", "COMPLETED", ""]),
                1
            ),
            (
                texts(&["app.tasks.send_email", "ISOLATED", "FAILED", "RATE_LIMITED"]),
                1
            ),
            (
                texts(&["app.tasks.send_email", "ISOLATED", "FAILED", "TASK_TIMEOUT"]),
                1
            ),
            (
                texts(&["app.tasks.send_email", "ISOLATED", "FAILED", "undeclared"]),
                1
            ),
            (
                texts(&[
                    "app.tasks.send_email",
                    "ISOLATED",
                    "WORKER_FAILURE",
                    "ATTEMPT_LOST_WITH_WORKER"
                ]),
                1
            ),
        ]
    );
    assert_eq!(
        watched
            .series(MetricId::TaskRunDuration)
            .iter()
            .map(|(labels, _)| labels[2].clone())
            .collect::<Vec<_>>(),
        vec!["CANCELLED", "COMPLETED", "FAILED", "WORKER_FAILURE"]
    );
}

/// The `error_code` label uses the closed catalog of built-in codes: each
/// code of the catalog is its own value, and a text of the retired 0.8
/// families is `undeclared`.
#[test]
fn the_error_code_label_holds_the_built_in_codes_of_the_closed_catalog() {
    let watched = declaring_telemetry();
    let task = claimed_task(ExecutionMode::Isolated);
    let read = ClaimRead::now();
    let placement = ChildPlacement::Placed(placed_after(read, Duration::ZERO));
    for code in BuiltInCode::ALL {
        let _noted = watched.telemetry.attempt_ended(
            &task,
            &placement,
            &failed_end(SeatEndCode::BodyEnded, code.as_str()),
        );
    }
    let _noted = watched.telemetry.attempt_ended(
        &task,
        &placement,
        &failed_end(SeatEndCode::BodyEnded, "CODE_OUTSIDE_THE_CATALOG"),
    );

    let codes: Vec<String> = counter_of(&watched, MetricId::TaskAttempts)
        .into_iter()
        .map(|(labels, _)| labels[3].clone())
        .collect();
    for code in BuiltInCode::ALL {
        assert!(codes.iter().any(|label| label == code.as_str()), "{code:?}");
    }
    assert!(codes.iter().any(|label| label == "undeclared"));
    assert!(!codes
        .iter()
        .any(|label| label == "CODE_OUTSIDE_THE_CATALOG"));
}

#[test]
fn an_end_with_no_child_an_unknown_end_and_a_lost_claim_count_apart_from_the_outcomes() {
    let watched = declaring_telemetry();
    let task = claimed_task(ExecutionMode::Isolated);
    let read = ClaimRead::now();
    let placed = ChildPlacement::Placed(placed_after(read, Duration::ZERO));

    let not_dispatched = watched.telemetry.attempt_ended(
        &task,
        &ChildPlacement::NotPlaced,
        &ReadEnd::NotDispatched(NotRunCause::QueueFull),
    );
    let unknown = watched
        .telemetry
        .attempt_ended(&task, &placed, &ReadEnd::EndUnknown);
    let lost = watched
        .telemetry
        .attempt_ended(&task, &placed, &ReadEnd::ClaimLost);

    for noted in [not_dispatched, unknown, lost] {
        assert_eq!(noted, EndNoted::NothingToRecord);
    }
    assert!(watched.series(MetricId::TaskAttempts).is_empty());
    assert_eq!(
        counter_of(&watched, MetricId::TaskClaimsReleased),
        vec![(texts(&["queue_full"]), 1)]
    );
    assert_eq!(
        counter_of(&watched, MetricId::TaskAttemptsEndNotKnown),
        vec![(texts(&["app.tasks.send_email", "default", "ISOLATED"]), 1)]
    );
}

#[test]
fn each_settlement_gives_a_record_time_and_only_a_scheduled_retry_counts_a_retry() {
    let watched = declaring_telemetry();
    let task = claimed_task(ExecutionMode::Isolated);
    let noted = EndNoted::Seen {
        seen: Instant::now(),
        error_code: watched
            .registry
            .labels()
            .error_codes
            .value_of_code("RATE_LIMITED"),
    };
    let retry = Settlement::Written(WrittenEnd::RetryScheduled {
        retry_count: 3,
        next_retry_at: Utc::now(),
    });
    let written = [
        retry,
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)),
        Settlement::Written(WrittenEnd::Terminal(TerminalState::Failed)),
        Settlement::Written(WrittenEnd::ClaimReleased),
        Settlement::NotHeld,
        Settlement::RecordedByCancel,
    ];
    let unwritten = [
        Settlement::LeftToRecovery,
        Settlement::HeldEndsAtBound,
        Settlement::WriteFailed,
    ];

    for settled in written.into_iter().chain(unwritten) {
        watched.telemetry.attempt_recorded(&task, noted, settled);
    }
    watched
        .telemetry
        .attempt_recorded(&task, EndNoted::NothingToRecord, retry);
    WorkerTelemetry::Off.attempt_recorded(&task, noted, retry);

    assert_eq!(
        counter_of(&watched, MetricId::TaskRetries),
        vec![(
            texts(&["app.tasks.send_email", "default", "RATE_LIMITED"]),
            1
        )]
    );
    match watched.series(MetricId::TaskRecordDuration).as_slice() {
        [(labels, SampleValue::Histogram { buckets, .. })] => {
            assert_eq!(labels, &texts(&["ISOLATED"]));
            assert_eq!(buckets.iter().sum::<u64>(), 6);
        }
        other => panic!("one record time series, not {other:?}"),
    }
}

#[test]
fn the_end_path_points_count_resends_refusals_and_span_ends_and_set_the_held_gauges() {
    let watched = WatchedTelemetry::new();

    watched.telemetry.end_retried(ResendCause::SendFailed);
    watched.telemetry.end_retried(ResendCause::QueueFull);
    watched.telemetry.end_retried(ResendCause::QueueFull);
    watched.telemetry.held_end_refused();
    watched.telemetry.end_write_span_ended();
    watched
        .telemetry
        .held_ends_changed(3, ByteSize::from_bytes(4_096));
    watched
        .telemetry
        .held_ends_changed(2, ByteSize::from_bytes(1_024));
    WorkerTelemetry::Off.held_end_refused();

    assert_eq!(
        counter_of(&watched, MetricId::EndPathRetries),
        vec![(texts(&["queue_full"]), 2), (texts(&["send_failed"]), 1)]
    );
    assert_eq!(
        counter_of(&watched, MetricId::EndPathHeldEndsRefused),
        vec![(Vec::new(), 1)]
    );
    assert_eq!(
        counter_of(&watched, MetricId::EndPathSpanEnded),
        vec![(Vec::new(), 1)]
    );
    assert_eq!(
        watched.series(MetricId::EndPathHeldEnds),
        vec![(Vec::new(), SampleValue::Gauge(2.0))]
    );
    assert_eq!(
        watched.series(MetricId::EndPathHeldBytes),
        vec![(Vec::new(), SampleValue::Gauge(1_024.0))]
    );
}

#[test]
fn each_pool_eviction_that_a_snapshot_reads_counts_once() {
    let watched = declaring_telemetry();

    watched.telemetry.pool_evictions_read(1);
    watched.telemetry.pool_evictions_read(0);
    watched.telemetry.pool_evictions_read(2);
    WorkerTelemetry::Off.pool_evictions_read(5);

    assert_eq!(
        watched.series(MetricId::PoolOversizedEvictions),
        vec![(Vec::<String>::new(), SampleValue::Counter(3))]
    );
}

#[test]
fn a_reaper_pass_counts_each_action_that_changed_rows_and_each_failed_step_counts_once() {
    use crate::worker::recovery::StepOutcome;
    use crate::worker::relay::RelayError;
    use perennial_core_store::broker::contract_breach::ContractBreach;
    use perennial_core_store::broker::expiry_and_orphans::{
        DeadlinePassReport, WakeUpDeadlinePassReport,
    };
    use perennial_core_store::broker::paused_queue_timers::PausedQueueTimerReport;
    use perennial_core_store::broker::run_limits::ArrivalPassReport;
    use perennial_core_store::broker::BrokerError;
    use perennial_core_store::history::errors::HistoryError;
    use perennial_core_store::history::outcomes::{MaintenancePassReport, SubStepOutcome};
    let watched = WatchedTelemetry::new();
    let breach = || HistoryError::from(ContractBreach::fact_missing("id range 4", "leaf"));
    let report = ReaperPassReport {
        lease_expired_returned: StepOutcome::Done(4),
        deadline_pass: StepOutcome::Done(DeadlinePassReport {
            expired_before_attempt: 2,
            expired_while_queue_paused: 0,
            expired_waiting_for_limit_place: 1,
            skipped: 9,
            not_ended_partition_missing: 8,
        }),
        wake_up_deadline_pass: StepOutcome::Done(WakeUpDeadlinePassReport {
            expired_waiting_for_limit_place: 0,
            cancelled_by_end_window_waiting_for_limit_place: 0,
            skipped: 2,
            not_ended_partition_missing: 8,
            paused_queue: PausedQueueTimerReport {
                entered_ending_by_end_window: 3,
                entered_ending_by_deadline: 7,
                skipped: 1,
                not_entered_partition_missing: 8,
            },
        }),
        arrival_pass: StepOutcome::Done(ArrivalPassReport {
            admitted_waiting: 5,
            queued_waiter: 0,
            refused_ended: 3,
            skipped: 0,
        }),
        grow_pass: StepOutcome::Failed(BrokerError::ConnectionFailed("x".to_owned())),
        idle_keys_swept: StepOutcome::Done(6),
        tasks_not_shared: StepOutcome::Done(Vec::new()),
        partition_maintenance: StepOutcome::Done(MaintenancePassReport {
            drop: SubStepOutcome::Failed(breach()),
            ..MaintenancePassReport::default()
        }),
        relay: StepOutcome::Failed(RelayError::Broker(BrokerError::ConnectionFailed(
            "x".to_owned(),
        ))),
        purge: StepOutcome::Failed(breach()),
        ..ReaperPassReport::default()
    };

    watched.telemetry.reaper_pass(&report);
    WorkerTelemetry::Off.reaper_pass(&report);

    assert_eq!(
        counter_of(&watched, MetricId::RecoveryRows),
        vec![
            (texts(&["arrival_admitted"]), 5),
            (texts(&["arrival_refused"]), 3),
            (texts(&["claim_lease_expired"]), 4),
            (texts(&["idle_limit_key_swept"]), 6),
            (texts(&["task_run_expired_before_attempt"]), 2),
            (texts(&["task_run_expired_waiting_for_place"]), 1),
            (
                texts(&["workflow_run_ending_by_deadline_while_queue_paused"]),
                7
            ),
            (
                texts(&["workflow_run_ending_by_end_window_while_queue_paused"]),
                3
            ),
        ]
    );
    assert_eq!(
        counter_of(&watched, MetricId::RecoveryPassFailures),
        vec![
            (texts(&["limit_grow"]), 1),
            (texts(&["partition_drop"]), 1),
            (texts(&["purge"]), 1),
            (texts(&["relay"]), 1),
        ]
    );
}

/// The gauge is 1 for each task that the last pass found on test or alone, under its
/// placement, and goes back to 0 when the task has another placement or shares a process. A
/// pass that did not read the placements changes nothing.
#[test]
fn a_task_that_shares_no_process_is_a_gauge_that_goes_back_to_zero() {
    use crate::worker::recovery::StepOutcome;
    use perennial_core_store::broker::task_placements::{NotSharedPlacement, TaskNotShared};
    let watched = declaring_telemetry();
    let found = |placements: &[NotSharedPlacement]| ReaperPassReport {
        tasks_not_shared: StepOutcome::Done(
            placements
                .iter()
                .map(|&placement| TaskNotShared {
                    task_name: "app.tasks.send_email".to_owned(),
                    placement,
                })
                .collect(),
        ),
        ..ReaperPassReport::default()
    };
    let series = || {
        let mut series = watched.series(MetricId::TasksNotShared);
        series.sort_by(|(left, _), (right, _)| left.cmp(right));
        series
    };
    let on_test = |value| {
        (
            texts(&["app.tasks.send_email", "on_test"]),
            SampleValue::Gauge(value),
        )
    };
    let alone = |value| {
        (
            texts(&["app.tasks.send_email", "runs_alone"]),
            SampleValue::Gauge(value),
        )
    };

    watched
        .telemetry
        .reaper_pass(&found(&[NotSharedPlacement::OnTest]));
    assert_eq!(series(), [on_test(1.0)]);
    watched
        .telemetry
        .reaper_pass(&found(&[NotSharedPlacement::RunsAlone]));
    assert_eq!(series(), [on_test(0.0), alone(1.0)]);
    watched.telemetry.reaper_pass(&ReaperPassReport::default());
    assert_eq!(series(), [on_test(0.0), alone(1.0)]);
    watched.telemetry.reaper_pass(&found(&[]));
    assert_eq!(series(), [on_test(0.0), alone(0.0)]);
}

/// The gauge holds what the last whole pass of each deadline step left waiting: a pass that
/// did not reach the steps changes nothing, and a pass that left no run sets 0.
#[test]
fn the_runs_that_wait_for_a_partition_are_a_gauge_that_goes_back_to_zero() {
    use crate::worker::recovery::StepOutcome;
    use perennial_core_store::broker::expiry_and_orphans::{
        DeadlinePassReport, WakeUpDeadlinePassReport,
    };
    use perennial_core_store::broker::paused_queue_timers::PausedQueueTimerReport;
    let watched = WatchedTelemetry::new();
    let waiting = |tasks, limit_waiters, paused_runs| ReaperPassReport {
        deadline_pass: StepOutcome::Done(DeadlinePassReport {
            not_ended_partition_missing: tasks,
            ..DeadlinePassReport::default()
        }),
        wake_up_deadline_pass: StepOutcome::Done(WakeUpDeadlinePassReport {
            not_ended_partition_missing: limit_waiters,
            paused_queue: PausedQueueTimerReport {
                not_entered_partition_missing: paused_runs,
                ..PausedQueueTimerReport::default()
            },
            ..WakeUpDeadlinePassReport::default()
        }),
        ..ReaperPassReport::default()
    };
    let series = || {
        let mut series = watched.series(MetricId::RecoveryRunsWaitingForPartition);
        series.sort_by(|(left, _), (right, _)| left.cmp(right));
        series
    };
    let expected = |tasks, wake_ups| {
        vec![
            (texts(&["task_deadlines"]), SampleValue::Gauge(tasks)),
            (texts(&["wake_up_deadlines"]), SampleValue::Gauge(wake_ups)),
        ]
    };

    watched.telemetry.reaper_pass(&waiting(4, 2, 3));
    assert_eq!(series(), expected(4.0, 5.0));
    watched.telemetry.reaper_pass(&ReaperPassReport::default());
    assert_eq!(series(), expected(4.0, 5.0));
    watched.telemetry.reaper_pass(&waiting(0, 0, 0));
    assert_eq!(series(), expected(0.0, 0.0));
}

fn report_with_failed_step(step: crate::worker::recovery::RecoveryStep) -> ReaperPassReport {
    use crate::worker::recovery::{RecoveryStep, StepOutcome};
    use crate::worker::relay::RelayError;
    use perennial_core_store::broker::contract_breach::ContractBreach;
    use perennial_core_store::broker::BrokerError;
    use perennial_core_store::history::errors::HistoryError;
    use perennial_core_store::history::outcomes::{MaintenancePassReport, SubStepOutcome};

    let broker_err = || BrokerError::ConnectionFailed("x".to_owned());
    let history_err = || HistoryError::from(ContractBreach::fact_missing("id range 4", "leaf"));
    let mut report = ReaperPassReport::default();
    match step {
        RecoveryStep::DeclareDead => report.declared_dead = StepOutcome::Failed(broker_err()),
        RecoveryStep::ReapDeadWorkers => report.reaped = StepOutcome::Failed(broker_err()),
        RecoveryStep::LeaseExpiry => {
            report.lease_expired_returned = StepOutcome::Failed(broker_err());
        }
        RecoveryStep::TaskDeadlines => report.deadline_pass = StepOutcome::Failed(broker_err()),
        RecoveryStep::WakeUpDeadlines => {
            report.wake_up_deadline_pass = StepOutcome::Failed(broker_err());
        }
        RecoveryStep::TaskArrivals => report.arrival_pass = StepOutcome::Failed(broker_err()),
        RecoveryStep::WorkflowArrivals => {
            report.workflow_arrival_pass = StepOutcome::Failed(broker_err());
        }
        RecoveryStep::LimitGrow => report.grow_pass = StepOutcome::Failed(broker_err()),
        RecoveryStep::IdleLimitKeys => report.idle_keys_swept = StepOutcome::Failed(broker_err()),
        RecoveryStep::TaskPlacements => {
            report.tasks_not_shared = StepOutcome::Failed(broker_err());
        }
        RecoveryStep::PartitionCoverage => {
            report.partition_maintenance = StepOutcome::Done(MaintenancePassReport {
                coverage: SubStepOutcome::Failed(history_err()),
                ..MaintenancePassReport::default()
            });
        }
        RecoveryStep::PartitionClose => {
            report.partition_maintenance = StepOutcome::Done(MaintenancePassReport {
                close: SubStepOutcome::Failed(history_err()),
                ..MaintenancePassReport::default()
            });
        }
        RecoveryStep::PartitionDrop => {
            report.partition_maintenance = StepOutcome::Done(MaintenancePassReport {
                drop: SubStepOutcome::Failed(history_err()),
                ..MaintenancePassReport::default()
            });
        }
        RecoveryStep::PartitionAnalyze => {
            report.partition_maintenance = StepOutcome::Done(MaintenancePassReport {
                analyze: SubStepOutcome::Failed(history_err()),
                ..MaintenancePassReport::default()
            });
        }
        RecoveryStep::OperationalSweeps => {
            report.operational_sweep = StepOutcome::Failed(broker_err());
        }
        RecoveryStep::Relay => report.relay = StepOutcome::Failed(RelayError::Broker(broker_err())),
        RecoveryStep::ChangeWaiters => {
            report.change_waiter_pass = StepOutcome::Failed(broker_err());
        }
        RecoveryStep::Purge => report.purge = StepOutcome::Failed(history_err()),
    }
    report
}

/// Each of the 17 steps counts under `perennial.recovery.pass.failures` with
/// the label of its own name, once for each pass in which it failed.
#[test]
fn each_failed_step_counts_under_the_label_of_its_name() {
    use crate::worker::recovery::RecoveryStep;
    let watched = WatchedTelemetry::new();
    for step in RecoveryStep::ALL {
        watched
            .telemetry
            .reaper_pass(&report_with_failed_step(step));
    }
    watched
        .telemetry
        .reaper_pass(&report_with_failed_step(RecoveryStep::Purge));

    let mut expected: Vec<(Vec<String>, u64)> = RecoveryStep::ALL
        .iter()
        .map(|step| {
            let count = if *step == RecoveryStep::Purge { 2 } else { 1 };
            (texts(&[step.name()]), count)
        })
        .collect();
    expected.sort();
    assert_eq!(
        counter_of(&watched, MetricId::RecoveryPassFailures),
        expected
    );
}

#[test]
fn a_wake_up_end_counts_its_seat_end_its_steps_and_its_run_time_and_an_unwritten_one_its_cause() {
    use perennial_core_durable::host::running_body::wake_up_report::{
        ChildAfterFrame, WakeUpEndedFrame, WakeUpPhase,
    };
    use perennial_core_model::core::reported_work::RssReading;
    let watched = declaring_telemetry();
    let wake_up = begun_wake_up(
        "wf.orders",
        perennial_core_model::core::task::execution::ExecutionMode::SharedAsync,
    );
    let frame = |ended_how: SeatEndCode, steps: i32| WakeUpEndedFrame {
        dispatch: None,
        workflow_run_id: uuid::Uuid::from_u128(1),
        claim_generation: 1,
        ended_how: ended_how.to_db_code(),
        steps_recorded: steps,
        phase_at_end: WakeUpPhase::FinalCommit,
        body_dropped_before_commit: true,
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    };
    let dispatched_at = Instant::now();
    let child_lost = crate::worker::executor::supervisor::ChildLost {
        cause: crate::worker::executor::supervisor::LossCause::KilledByParent,
        exit: crate::worker::executor::supervisor::ChildExit::ExitUnknown,
        partial: crate::worker::executor::supervisor::PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).unwrap(),
    };
    let exit = crate::worker::executor::slots::ChildExitReport::new(
        perennial_core_model::core::task::execution::ExecutionMode::SharedAsync,
        0,
        crate::worker::executor::slots::child_exit::trigger_of_loss(&child_lost),
        Vec::new(),
        Vec::new(),
        &child_lost,
    );
    let lost_with_child = WakeUpEnd::LostWithChild(
        crate::worker::executor::slots::ChildExitReport::wake_up_share_of(
            &exit,
            uuid::Uuid::from_u128(1),
        ),
    );

    for end in [
        WakeUpEnd::Ended(frame(SeatEndCode::Suspended, 2)),
        WakeUpEnd::Ended(frame(SeatEndCode::Suspended, 1)),
        WakeUpEnd::Ended(frame(SeatEndCode::WorkflowRunEnded, 0)),
        WakeUpEnd::EndUnknown {
            pid: ProcessId::new(9).unwrap(),
        },
        WakeUpEnd::NotDispatched(NotRunCause::PoolStopping),
        WakeUpEnd::NotBegun,
        // Counted by the settlement of its exit, not here: only its time.
        lost_with_child,
    ] {
        watched
            .telemetry
            .wake_up_ended(&end, &wake_up, dispatched_at);
    }

    assert_eq!(
        counter_of(&watched, MetricId::WorkflowWakeUps),
        vec![
            (texts(&["wf.orders", "SUSPENDED"]), 2),
            (texts(&["wf.orders", "WORKFLOW_RUN_ENDED"]), 1)
        ]
    );
    assert_eq!(
        counter_of(&watched, MetricId::WorkflowWakeUpsUnwritten),
        vec![
            (texts(&["end_unknown"]), 1),
            (texts(&["not_begun"]), 1),
            (texts(&["not_dispatched"]), 1)
        ]
    );
    assert_eq!(
        counter_of(&watched, MetricId::WorkflowStepsRecorded),
        vec![(Vec::new(), 3)]
    );
    match watched.series(MetricId::WorkflowWakeUpDuration).as_slice() {
        [(labels, SampleValue::Histogram { buckets, .. })] => {
            assert_eq!(labels, &texts(&["wf.orders", "SHARED_ASYNC"]));
            assert_eq!(buckets.iter().sum::<u64>(), 4);
        }
        other => panic!("one wake-up duration series, not {other:?}"),
    }
}

/// The frame of a wake-up holds its step count only when its engine ended it:
/// the six clean ends. After every other end the server counts the steps, and
/// the number in the frame is not the count.
#[test]
fn a_frame_adds_its_steps_only_for_an_end_that_the_engine_made() {
    use perennial_core_durable::host::running_body::wake_up_report::{
        ChildAfterFrame, WakeUpEndedFrame, WakeUpPhase,
    };
    use perennial_core_model::core::reported_work::RssReading;
    let watched = WatchedTelemetry::new();
    let wake_up = begun_wake_up(
        "wf.orders",
        perennial_core_model::core::task::execution::ExecutionMode::Isolated,
    );
    for ended_how in SeatEndCode::ALL {
        if !ended_how.is_wake_up_code() {
            continue;
        }
        let end = WakeUpEnd::Ended(WakeUpEndedFrame {
            dispatch: None,
            workflow_run_id: uuid::Uuid::from_u128(1),
            claim_generation: 1,
            ended_how: ended_how.to_db_code(),
            steps_recorded: 1,
            phase_at_end: WakeUpPhase::FinalCommit,
            body_dropped_before_commit: true,
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        });
        watched
            .telemetry
            .wake_up_ended(&end, &wake_up, Instant::now());
    }
    assert_eq!(
        counter_of(&watched, MetricId::WorkflowStepsRecorded),
        vec![(Vec::new(), 6)]
    );
}

#[test]
fn a_seat_end_code_that_the_database_does_not_know_is_counted_nowhere() {
    use perennial_core_durable::host::running_body::wake_up_report::{
        ChildAfterFrame, WakeUpEndedFrame, WakeUpPhase,
    };
    use perennial_core_model::core::reported_work::RssReading;
    let watched = WatchedTelemetry::new();
    let wake_up = begun_wake_up(
        "wf.orders",
        perennial_core_model::core::task::execution::ExecutionMode::Isolated,
    );
    let end = WakeUpEnd::Ended(WakeUpEndedFrame {
        dispatch: None,
        workflow_run_id: uuid::Uuid::from_u128(1),
        claim_generation: 1,
        ended_how: 9_999,
        steps_recorded: 1,
        phase_at_end: WakeUpPhase::FinalCommit,
        body_dropped_before_commit: true,
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    });

    watched
        .telemetry
        .wake_up_ended(&end, &wake_up, Instant::now());

    assert!(watched.series(MetricId::WorkflowWakeUps).is_empty());
    assert!(watched
        .counted_series(MetricId::WorkflowStepsRecorded)
        .is_empty());
}

#[test]
fn a_refused_schedule_fire_counts_under_its_schedule_and_cause() {
    use super::workflow_points::RefusedSchedule;
    let watched = declaring_telemetry();
    let code = |name: &str| RefusedSchedule::OwnedByCode {
        name: name.to_owned(),
    };

    for (schedule, cause) in [
        (code("nightly"), ScheduleRefusalCause::RunLimitFull),
        (code("nightly"), ScheduleRefusalCause::RunLimitFull),
        (code("ghost"), ScheduleRefusalCause::IdRangeClosed),
        (
            RefusedSchedule::OwnedByData,
            ScheduleRefusalCause::IdRangeClosed,
        ),
        (
            RefusedSchedule::Removed {
                name: "nightly".to_owned(),
            },
            ScheduleRefusalCause::IdRangeClosed,
        ),
        (
            RefusedSchedule::NotRead,
            ScheduleRefusalCause::IdRangeClosed,
        ),
    ] {
        watched.telemetry.schedule_fire_refused(&schedule, cause);
    }
    WorkerTelemetry::Off
        .schedule_fire_refused(&code("nightly"), ScheduleRefusalCause::IdRangeClosed);

    assert_eq!(
        counter_of(&watched, MetricId::ScheduleFiresRefused),
        vec![
            (texts(&["(data_schedule)", "ID_RANGE_CLOSED"]), 1),
            (texts(&["(unknown)", "ID_RANGE_CLOSED"]), 2),
            (texts(&["nightly", "ID_RANGE_CLOSED"]), 1),
            (texts(&["nightly", "RUN_LIMIT_FULL"]), 2),
        ]
    );
}

#[test]
fn a_deferred_schedule_fire_counts_under_its_schedule_and_cause_and_not_as_refused() {
    use super::workflow_points::RefusedSchedule;
    use perennial_core_model::core::fire_deferral::FireDeferralCause;
    let watched = declaring_telemetry();
    let nightly = RefusedSchedule::OwnedByCode {
        name: "nightly".to_owned(),
    };

    for cause in FireDeferralCause::ALL {
        watched.telemetry.schedule_fire_deferred(&nightly, cause);
    }
    watched
        .telemetry
        .schedule_fire_deferred(&nightly, FireDeferralCause::DayStorageNotMade);
    WorkerTelemetry::Off.schedule_fire_deferred(&nightly, FireDeferralCause::IdRangeNotOpen);

    assert_eq!(
        counter_of(&watched, MetricId::ScheduleFiresDeferred),
        vec![
            (texts(&["nightly", "DAY_STORAGE_MADE_BY_ANOTHER_WORKER"]), 1),
            (texts(&["nightly", "DAY_STORAGE_NOT_MADE"]), 2),
            (texts(&["nightly", "ID_RANGE_NOT_OPEN"]), 1),
        ]
    );
    assert!(watched
        .counted_series(MetricId::ScheduleFiresRefused)
        .is_empty());
}

/// A wake-up that a child exit took counts under the seat end that the
/// settlement wrote, once; a settlement that wrote nothing counts as
/// unwritten, and the time of the wake-up is observed either way.
#[test]
fn a_wake_up_lost_with_its_child_counts_under_its_settled_seat_end_and_not_as_unwritten() {
    use crate::worker::executor::slots::WakeUpSettlement;
    use perennial_core_store::workflow_engine::unbegun_wake_up::WakeUpReleaseOutcome;
    let watched = declaring_telemetry();
    let wake_up = begun_wake_up(
        "wf.orders",
        perennial_core_model::core::task::execution::ExecutionMode::Isolated,
    );

    for (seat_end, settlement) in [
        (
            SeatEndCode::CrashedAloneInFreshChildProcess,
            WakeUpSettlement::Released(WakeUpReleaseOutcome::Released),
        ),
        (
            SeatEndCode::LostWithSharedChildProcess,
            WakeUpSettlement::Released(WakeUpReleaseOutcome::Quarantined),
        ),
        (SeatEndCode::StuckChildKilled, WakeUpSettlement::NotWritten),
    ] {
        watched
            .telemetry
            .wake_up_exit_settled(&wake_up, seat_end, &settlement);
    }
    WorkerTelemetry::Off.wake_up_exit_settled(
        &wake_up,
        SeatEndCode::StuckChildKilled,
        &WakeUpSettlement::NotWritten,
    );

    assert_eq!(
        counter_of(&watched, MetricId::WorkflowWakeUps),
        vec![
            (
                texts(&["wf.orders", "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS"]),
                1
            ),
            (texts(&["wf.orders", "LOST_WITH_SHARED_CHILD_PROCESS"]), 1),
        ]
    );
    assert_eq!(
        counter_of(&watched, MetricId::WorkflowWakeUpsUnwritten),
        vec![(texts(&["write_failed"]), 1)]
    );
}

#[test]
fn a_relay_pass_counts_each_result_that_handled_a_command() {
    use crate::worker::relay::{RefusedCall, RelayPassReport};
    use perennial_core_model::catalog::InvalidCallCode;
    use perennial_core_model::events::HeldCallReasonNotice;
    let watched = WatchedTelemetry::new();
    let refused = |verb, refusal| RefusedCall { verb, refusal };
    let limit_full = HeldCallRefusalNotice::Reason {
        code: HeldCallReasonNotice::RunLimitFull,
    };
    let too_large = HeldCallRefusalNotice::InvalidCall {
        code: InvalidCallCode::ValueTooLarge,
    };
    // A code that no apply stores: its series is the one of every such code.
    let unlisted = HeldCallRefusalNotice::InvalidCall {
        code: InvalidCallCode::BatchEmpty,
    };
    let report = RelayPassReport {
        applied: 4,
        replayed: 1,
        refused: vec![
            refused(HeldCallVerbNotice::Send, limit_full),
            refused(HeldCallVerbNotice::Send, limit_full),
            refused(HeldCallVerbNotice::Signal, too_large),
            refused(HeldCallVerbNotice::Rerun, unlisted),
        ],
        ..RelayPassReport::default()
    };

    watched
        .telemetry
        .relay_pass(RelaySource::PerennialDatabase, &report);
    watched
        .telemetry
        .relay_pass(RelaySource::AppDatabase, &RelayPassReport::default());

    assert_eq!(
        counter_of(&watched, MetricId::RelayCommands),
        vec![
            (texts(&["perennial_database", "applied"]), 4),
            (texts(&["perennial_database", "replayed"]), 1),
        ]
    );
    assert_eq!(
        counter_of(&watched, MetricId::HeldCallsRefused),
        vec![
            (texts(&["RERUN", "(unlisted)"]), 1),
            (texts(&["SEND", "RUN_LIMIT_FULL"]), 2),
            (texts(&["SIGNAL", "VALUE_TOO_LARGE"]), 1),
        ]
    );
}

#[test]
fn a_relayed_command_that_ran_out_of_its_time_counts_as_deferred() {
    use crate::worker::relay::{RelayError, RelayFailedStep, RelayFailure, RelayPassReport};
    let watched = WatchedTelemetry::new();
    let out_of_time = RelayFailure {
        command_id: uuid::Uuid::from_u128(1),
        step: RelayFailedStep::Apply,
        cause: RelayError::RerunNotPrepared {
            cause: "a lock was not free".to_owned(),
        },
    };
    let report = RelayPassReport {
        ran_out_of_time: vec![out_of_time],
        ..RelayPassReport::default()
    };

    watched
        .telemetry
        .relay_pass(RelaySource::AppDatabase, &report);

    assert_eq!(
        counter_of(&watched, MetricId::RelayCommands),
        vec![(texts(&["app_database", "deferred"]), 1)]
    );
}

/// A stopped attempt (outcome `CANCELLED`) has no error code, whatever code
/// its end carries: a code of the stop (`TASK_CANCELLED`) never becomes a
/// label value of `perennial.task.attempts`.
#[test]
fn an_attempt_with_the_outcome_cancelled_always_counts_with_the_empty_error_code() {
    let watched = declaring_telemetry();
    let task = claimed_task(ExecutionMode::Isolated);
    let read = ClaimRead::now();
    let placement = ChildPlacement::Placed(placed_after(read, Duration::ZERO));

    for end in [
        failed_end(SeatEndCode::StoppedAtStopRequest, "TASK_CANCELLED"),
        failed_end(SeatEndCode::StoppedAtStopRequest, "CANCELLED_BY_RUN"),
        failed_end(SeatEndCode::StoppedAtStopRequest, "RATE_LIMITED"),
        ReadEnd::Cancelled,
    ] {
        let _noted = watched.telemetry.attempt_ended(&task, &placement, &end);
    }

    assert_eq!(
        counter_of(&watched, MetricId::TaskAttempts),
        vec![(
            texts(&["app.tasks.send_email", "ISOLATED", "CANCELLED", ""]),
            4
        )]
    );
}

/// A retry has a cause: `perennial.task.retries` never holds the empty text.
/// An end with no code that schedules a retry counts under `undeclared`.
#[test]
fn a_retry_never_counts_with_the_empty_error_code() {
    let watched = declaring_telemetry();
    let task = claimed_task(ExecutionMode::Isolated);
    let retry = Settlement::Written(WrittenEnd::RetryScheduled {
        retry_count: 3,
        next_retry_at: Utc::now(),
    });
    let codes = &watched.registry.labels().error_codes;

    for error_code in [
        codes.value_of_code("RATE_LIMITED"),
        codes.value_of_code(BuiltInCode::TaskTimeout.as_str()),
        perennial_core_telemetry::telemetry::declared::ErrorCodeValue::NO_ERROR_CODE,
    ] {
        let noted = EndNoted::Seen {
            seen: Instant::now(),
            error_code,
        };
        watched.telemetry.attempt_recorded(&task, noted, retry);
    }

    assert_eq!(
        counter_of(&watched, MetricId::TaskRetries),
        vec![
            (
                texts(&["app.tasks.send_email", "default", "RATE_LIMITED"]),
                1
            ),
            (
                texts(&["app.tasks.send_email", "default", "TASK_TIMEOUT"]),
                1
            ),
            (texts(&["app.tasks.send_email", "default", "undeclared"]), 1),
        ]
    );
    let retry_codes: Vec<String> = counter_of(&watched, MetricId::TaskRetries)
        .into_iter()
        .map(|(labels, _)| labels[2].clone())
        .collect();
    assert!(retry_codes.iter().all(|code| !code.is_empty()));
}

#[test]
fn the_beat_and_listener_points_count_failed_beats_and_listener_events() {
    use perennial_core_telemetry::telemetry::labels::ListenerEvent;
    let watched = WatchedTelemetry::new();

    watched.telemetry.beats_failed_read(2);
    watched.telemetry.beats_failed_read(0);
    watched.telemetry.listener_event(ListenerEvent::Reconnected);
    watched.telemetry.listener_event(ListenerEvent::Reconnected);
    watched.telemetry.listener_event(ListenerEvent::Stopped);
    WorkerTelemetry::Off.beats_failed_read(7);
    WorkerTelemetry::Off.listener_event(ListenerEvent::Stopped);

    assert_eq!(
        counter_of(&watched, MetricId::BeatsFailed),
        vec![(Vec::new(), 2)]
    );
    assert_eq!(
        counter_of(&watched, MetricId::ListenerEvents),
        vec![(texts(&["reconnected"]), 2), (texts(&["stopped"]), 1)]
    );
}

/// A child process incident with one suspect group of `runs` run ids: an
/// event whose wire form grows with `runs`.
fn incident_with_runs(runs: usize) -> FeedNotice {
    let ids: Vec<uuid::Uuid> = (0..runs)
        .map(|at| uuid::Uuid::from_u128(at as u128))
        .collect();
    FeedNotice {
        event: FeedEventNotice::ChildProcessIncident {
            incident_id: 1,
            at: Utc::now(),
            execution_mode: IncidentModeNotice::SharedThread,
            exit_kind: ChildProcessExitKind::ALL[0],
            worker_id: 1,
            exit_value: OptionalCount::Absent,
            suspect_count: BoundedU32::try_from(1).unwrap(),
            suspects: IncidentSuspectsNotice::Groups {
                groups: SuspectGroupList::new(vec![SuspectGroupNotice::TaskRuns {
                    name: BoundedText::new("jobs.send_mail".to_owned()).unwrap(),
                    count: BoundedU32::try_from(1).unwrap(),
                    already_suspects: BoundedU32::try_from(0).unwrap(),
                    runs: SuspectRunIds::new(ids).unwrap(),
                }])
                .unwrap(),
            },
        },
    }
}

fn wire_bytes(notice: FeedNotice) -> usize {
    EncodedEvent::of(notice.into()).wire_bytes()
}

fn byte_bound(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).unwrap()
}

#[tokio::test]
async fn a_queued_event_holds_the_wire_form_that_the_byte_bound_counted_and_the_writer_sends() {
    let registry = worker_registry();
    let (on, mut queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        capacity(8),
        byte_bound(1 << 20),
        SentEventTypes::all(),
    )
    .expect("the telemetry of a worker registry");
    let counted = wire_bytes(numbered_notice(7));

    let offered = on.emit(|| numbered_notice(7));

    assert_eq!(offered, Emitted::Offered(Offer::Queued));
    let waiting = queue.take_waiting(capacity(8));
    assert_eq!(waiting.len(), 1);
    let wire = waiting[0].wire().expect("the event has a wire form");
    assert_eq!(wire.as_str().len(), counted);
    let encoded_again = WireEvent::of(waiting[0].event()).expect("encodes");
    assert_eq!(wire.as_str(), encoded_again.as_str());
}

#[tokio::test]
async fn an_event_that_does_not_fit_the_byte_bound_is_dropped_while_the_count_has_room() {
    let small = wire_bytes(numbered_notice(0));
    let large = wire_bytes(incident_with_runs(32));
    assert!(large > 4 * small, "{large} against {small}");
    let registry = worker_registry();
    let (on, mut queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        capacity(64),
        byte_bound(small + large - 1),
        SentEventTypes::all(),
    )
    .expect("the telemetry of a worker registry");

    let first = on.emit(|| numbered_notice(0));
    let too_large = on.emit(|| incident_with_runs(32));
    let second = on.emit(|| numbered_notice(1));

    assert_eq!(first, Emitted::Offered(Offer::Queued));
    assert_eq!(
        too_large,
        Emitted::Offered(Offer::Dropped(EventDropCause::QueueFull))
    );
    assert_eq!(second, Emitted::Offered(Offer::Queued));
    assert_eq!(
        counted_series_of(&registry, MetricId::EventsDropped),
        vec![(vec!["queue_full".to_owned()], SampleValue::Counter(1))]
    );
    assert_eq!(
        numbers_of_encoded(&queue.take_waiting(capacity(8))),
        vec![0, 1]
    );
    // The read gave the bytes back: the large event fits an empty queue.
    let after_read = on.emit(|| incident_with_runs(32));
    assert_eq!(after_read, Emitted::Offered(Offer::Queued));
}

#[tokio::test]
async fn small_events_fill_the_queue_to_its_count_bound_under_the_byte_bound() {
    let registry = worker_registry();
    let (on, mut queue) = TelemetryOn::with_event_queue(
        Arc::clone(&registry),
        EVENT_QUEUE_CAPACITY,
        EVENT_QUEUE_BYTE_BOUND,
        SentEventTypes::all(),
    )
    .expect("the telemetry of a worker registry");
    let count = EVENT_QUEUE_CAPACITY.get();

    let offers: Vec<Emitted> = (0..=count)
        .map(|slot| on.emit(|| numbered_notice(slot as u32)))
        .collect();

    let queued = offers
        .iter()
        .filter(|offer| **offer == Emitted::Offered(Offer::Queued))
        .count();
    assert_eq!(queued, count);
    assert_eq!(
        offers[count],
        Emitted::Offered(Offer::Dropped(EventDropCause::QueueFull))
    );
    assert_eq!(queue.take_waiting(capacity(count + 1)).len(), count);
}
