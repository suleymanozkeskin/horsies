//! The feed sequencer loop: the stall clock, the kinds of the moved events,
//! the position of a pass, and the loop on a database with its telemetry.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::feed_sequencer::{count_heads, FeedSequencerLoop, PassPlan, StallClock};
use crate::worker::telemetry::WorkerTelemetry;
use crate::worker_test_support::telemetry::WatchedTelemetry;
use perennial_core_model::catalog::{WorkflowEventKind, WorkflowOrigin};
use perennial_core_model::core::defaults::FEED_WHOLE_TABLE_INTERVAL_SECS;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::owed_notices::NoticePump;
use perennial_core_store::broker::pools::{
    open_pools_with_held_pump_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::feed::health::{PendingGroups, PendingSnapshot};
use perennial_core_store::feed::packed::PackedEvent;
use perennial_core_store::feed::sequencer::{
    sequence_once, GroupsLeft, SequenceBatch, SequenceScope, SequencerOutcome,
};
use perennial_core_store::feed::support::{
    counter_next_position, event_of, feed_fixture, pending_groups, write_group,
};
use perennial_core_store::test_support::LogCapture;
use perennial_core_telemetry::telemetry::catalog::MetricId;
use perennial_core_telemetry::telemetry::labels::{RunFamily, SignalOutcome};
use perennial_core_telemetry::telemetry::registry::SampleValue;

fn pending(oldest: Option<i64>) -> PendingSnapshot {
    PendingSnapshot {
        groups: match oldest {
            Some(_) => PendingGroups::Exactly(1),
            None => PendingGroups::Exactly(0),
        },
        oldest_pending_xact_id: oldest,
        next_xact_id: 1_000,
        open_xact_ids: Vec::new(),
    }
}

#[test]
fn the_stall_time_grows_while_the_oldest_group_waits_and_resets_when_it_moves_or_none_waits() {
    let start = Instant::now();
    let mut clock = StallClock::start(pending(Some(10)), start);

    assert_eq!(
        clock.read(pending(Some(10)), start + Duration::from_secs(1)),
        Duration::from_secs(1)
    );
    assert_eq!(
        clock.read(pending(Some(10)), start + Duration::from_secs(3)),
        Duration::from_secs(3)
    );
    // The oldest group moved and a newer one waits: not stalled.
    assert_eq!(
        clock.read(pending(Some(12)), start + Duration::from_secs(4)),
        Duration::ZERO
    );
    assert_eq!(
        clock.read(pending(Some(12)), start + Duration::from_secs(6)),
        Duration::from_secs(2)
    );
    // Nothing waits.
    assert_eq!(
        clock.read(pending(None), start + Duration::from_secs(7)),
        Duration::ZERO
    );
    // A group that appears after an empty read starts a new wait.
    assert_eq!(
        clock.read(pending(Some(20)), start + Duration::from_secs(8)),
        Duration::ZERO
    );
    assert_eq!(
        clock.read(pending(Some(20)), start + Duration::from_secs(9)),
        Duration::from_secs(1)
    );
}

fn event_with(kind: FeedEventKind, data: Vec<u8>, reason: Option<&str>) -> PackedEvent {
    PackedEvent {
        data,
        reason: reason.map(str::to_owned),
        ..event_of(kind, Uuid::new_v4(), Utc::now())
    }
}

/// Writes three groups of different widths, with data and reasons of
/// different lengths: 1, 3 and 1 events.
async fn write_groups_of_different_widths(observer: &tokio_postgres::Client) {
    write_group(
        observer,
        &[event_with(FeedEventKind::TaskRunSent, Vec::new(), None)],
    )
    .await;
    write_group(
        observer,
        &[
            event_with(
                FeedEventKind::WorkflowRunEvent,
                vec![7; 10],
                Some("a reason"),
            ),
            event_with(FeedEventKind::WakeUpEnded, vec![1; 300], None),
            event_with(
                FeedEventKind::WorkflowRunEvent,
                Vec::new(),
                Some("another reason"),
            ),
        ],
    )
    .await;
    write_group(
        observer,
        &[event_with(
            FeedEventKind::ScheduleFireRefused,
            vec![9; 1_024],
            Some("r"),
        )],
    )
    .await;
}

#[tokio::test]
async fn a_pass_gives_its_last_position_and_the_kinds_of_its_groups_are_counted_exactly() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let pump = open_pools_with_held_pump_for_test_url(fx.pool.url());
    write_groups_of_different_widths(&observer).await;

    let pass = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        Some(&pump),
    )
    .await
    .expect("the sequencer");

    assert_eq!(
        pass,
        SequencerOutcome::Moved {
            groups: 3,
            last_position: 3,
            left: GroupsLeft::None
        }
    );
    assert_eq!(counter_next_position(&observer).await, Some(4));
    let heads = count_heads(&fx.core, StatementLog::Off, 3, 3)
        .await
        .expect("the heads");
    assert_eq!(
        heads.kinds.entries(),
        &[
            (FeedEventKind::TaskRunSent, 1),
            (FeedEventKind::WakeUpEnded, 1),
            (FeedEventKind::WorkflowRunEvent, 2),
            (FeedEventKind::ScheduleFireRefused, 1),
        ]
    );
    // Only the last group.
    let last = count_heads(&fx.core, StatementLog::Off, 1, 3)
        .await
        .expect("the heads");
    assert_eq!(
        last.kinds.entries(),
        &[(FeedEventKind::ScheduleFireRefused, 1)]
    );
    let second_pass = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        Some(&pump),
    )
    .await
    .expect("the sequencer");
    assert_eq!(second_pass, SequencerOutcome::NothingPending);
}

/// The head count reads the origin of a sent and of a started run, and the
/// event kind of a workflow event, from the packed bytes.
#[tokio::test]
async fn the_heads_of_a_pass_name_the_started_end_hooks_and_the_signals() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let with_code = |kind: FeedEventKind, code: i16| PackedEvent {
        code,
        ..event_of(kind, Uuid::new_v4(), Utc::now())
    };
    write_group(
        &observer,
        &[
            with_code(
                FeedEventKind::TaskRunSent,
                TaskRunOrigin::RunHook.to_db_code(),
            ),
            with_code(FeedEventKind::TaskRunSent, TaskRunOrigin::Send.to_db_code()),
            with_code(
                FeedEventKind::WorkflowRunStarted,
                WorkflowOrigin::EndHook.to_db_code(),
            ),
            with_code(
                FeedEventKind::WorkflowRunEvent,
                WorkflowEventKind::SignalConsumed.to_db_code(),
            ),
        ],
    )
    .await;
    let pass = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        None,
    )
    .await
    .expect("the sequencer");
    assert_eq!(
        pass,
        SequencerOutcome::Moved {
            groups: 1,
            last_position: 1,
            left: GroupsLeft::None
        }
    );

    let heads = count_heads(&fx.core, StatementLog::Off, 1, 1)
        .await
        .expect("the heads");

    assert_eq!(
        heads.hooks_started,
        vec![(RunFamily::Task, 1), (RunFamily::Workflow, 1)]
    );
    assert_eq!(heads.signals, vec![(SignalOutcome::Consumed, 1)]);
    assert!(heads.unrecognised.is_empty(), "{:?}", heads.unrecognised);
}

#[tokio::test]
async fn a_pass_that_finds_the_sequencer_lock_held_moves_nothing_and_says_so() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let pump = open_pools_with_held_pump_for_test_url(fx.pool.url());
    write_group(
        &observer,
        &[event_of(
            FeedEventKind::TaskRunSent,
            Uuid::new_v4(),
            Utc::now(),
        )],
    )
    .await;
    let holder = perennial_core_store::test_support::connect(fx.pool.url()).await;
    holder
        .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(1213354831, 0)")
        .await
        .expect("the holder takes the sequencer lock");

    let pass = sequence_once(
        &fx.core,
        StatementLog::Off,
        SequenceBatch::DESIGN,
        SequenceScope::FromTheLastPass,
        Some(&pump),
    )
    .await
    .expect("the sequencer");

    assert_eq!(pass, SequencerOutcome::AnotherSequencerRuns);
    assert_eq!(pending_groups(&observer).await, 1);
    holder.batch_execute("ROLLBACK").await.expect("release");
}

fn counter_total(watched: &WatchedTelemetry, metric: MetricId) -> u64 {
    watched
        .series(metric)
        .iter()
        .map(|(_, value)| match value {
            SampleValue::Counter(count) => *count,
            other @ (SampleValue::Gauge(_) | SampleValue::Histogram { .. }) => {
                panic!("{metric:?} is a counter, got {other:?}")
            }
        })
        .sum()
}

/// The loop moves groups that writers committed, counts their kinds under
/// `perennial.feed.events`, and stops at its stop token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_loop_moves_the_pending_groups_counts_their_kinds_and_stops_at_its_stop() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    for _ in 0..4 {
        write_group(
            &observer,
            &[
                event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now()),
                event_of(FeedEventKind::TaskRunEnded, Uuid::new_v4(), Utc::now()),
            ],
        )
        .await;
    }
    let watched = WatchedTelemetry::new();
    let sequencer = FeedSequencerLoop {
        pool: Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        log: StatementLog::Off,
        pump: open_pools_with_held_pump_for_test_url(fx.pool.url()),
        telemetry: watched.telemetry.clone(),
    };
    let stop = CancellationToken::new();
    let running = tokio::spawn({
        let stop = stop.clone();
        async move { sequencer.run(&stop).await }
    });

    // The gauge holds the last look: the look after the move finds nothing.
    let nothing_pending = || {
        watched
            .series(MetricId::FeedPendingGroups)
            .iter()
            .any(|(_, value)| *value == SampleValue::Gauge(0.0))
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while pending_groups(&observer).await > 0
        || counter_total(&watched, MetricId::FeedEvents) < 8
        || !nothing_pending()
    {
        assert!(
            Instant::now() < deadline,
            "the loop did not move the groups"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .expect("the loop returns at its stop")
        .expect("the loop did not panic");

    assert_eq!(counter_total(&watched, MetricId::FeedSequencerGroups), 4);
    assert_eq!(
        watched.counted_series(MetricId::FeedEvents),
        vec![
            (vec!["TASK_RUN_ENDED".to_owned()], SampleValue::Counter(4)),
            (vec!["TASK_RUN_SENT".to_owned()], SampleValue::Counter(4)),
        ]
    );
}

/// How often each statement of the feed loop ran, by name.
fn times_run(capture: &LogCapture, statement: &str) -> usize {
    capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter(|event| event.field("statement") == Some(statement))
        .count()
}

/// The statement of one look at the pending groups.
const LOOK: &str = "feed_health_read_pending";
/// The statement of one sequencer transaction.
const SEQUENCE: &str = "feed_sequencer_sequence";

/// The first turn makes one transaction, over the whole table. After it, with
/// nothing pending, the loop only looks: it makes no sequencer transaction,
/// also after a poke. A group that no poke follows still moves, and one
/// transaction moves it: none follows to find nothing.
#[tokio::test]
async fn an_idle_loop_only_looks_after_its_first_pass_and_a_group_without_a_poke_moves_in_one() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let pools = open_pools_with_held_pump_for_test_url(fx.pool.url());
    let sequencer = FeedSequencerLoop {
        pool: Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        log: StatementLog::Info,
        pump: Arc::clone(&pools),
        telemetry: WatchedTelemetry::new().telemetry.clone(),
    };
    let stop = CancellationToken::new();
    let turns = sequencer.run_turns(stop.clone());
    let watched = async {
        let bound = Instant::now() + Duration::from_secs(30);
        let wait = async |what: &str, reached: &dyn Fn() -> bool| {
            while !reached() {
                assert!(Instant::now() < bound, "not reached: {what}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        wait("two looks with nothing pending", &|| {
            times_run(&capture, LOOK) >= 2
        })
        .await;
        let looks = times_run(&capture, LOOK);
        NoticePump::poke(&pools);
        wait("the look after the poke", &|| {
            times_run(&capture, LOOK) > looks
        })
        .await;
        assert_eq!(times_run(&capture, SEQUENCE), 1);

        write_group(
            &observer,
            &[event_of(
                FeedEventKind::TaskRunSent,
                Uuid::new_v4(),
                Utc::now(),
            )],
        )
        .await;
        while pending_groups(&observer).await > 0 {
            assert!(Instant::now() < bound, "the group did not move");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let looks = times_run(&capture, LOOK);
        wait("two looks after the move", &|| {
            times_run(&capture, LOOK) >= looks + 2
        })
        .await;
        assert_eq!(times_run(&capture, SEQUENCE), 2);
        stop.cancel();
    };
    tokio::join!(turns, watched);
}

#[test]
fn a_plan_looks_at_the_whole_table_first_and_again_after_its_interval() {
    let start = Instant::now();
    let interval = Duration::from_secs(FEED_WHOLE_TABLE_INTERVAL_SECS);
    let first = PassPlan::first(start);
    assert_eq!(first.scope(start), SequenceScope::WholeTable);
    let next = first.after_a_commit(SequenceScope::WholeTable, start);
    assert_eq!(next.scope(start), SequenceScope::FromTheLastPass);
    let later = next.after_a_commit(SequenceScope::FromTheLastPass, start + interval / 2);
    assert_eq!(
        later.scope(start + interval),
        SequenceScope::WholeTable,
        "a pass from the last place does not move the time of the next whole look"
    );
}

#[test]
fn a_plan_halves_its_batch_after_a_failure_and_doubles_it_after_a_commit() {
    let start = Instant::now();
    let failed = PassPlan::first(start).after_a_failure(SequenceScope::WholeTable, start);
    assert_eq!(failed.batch(), SequenceBatch::DESIGN.halved());
    assert_eq!(
        failed.scope(start),
        SequenceScope::FromTheLastPass,
        "a failed whole look waits for its next time"
    );
    let ended = failed.after_a_commit(SequenceScope::FromTheLastPass, start);
    assert_eq!(ended.batch(), SequenceBatch::DESIGN);
}

/// Without telemetry nobody takes the counts of a pass, so the loop does not
/// read the moved groups again.
#[tokio::test]
async fn a_loop_without_telemetry_moves_the_groups_and_reads_no_counts() {
    let fx = feed_fixture().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let event = event_of(FeedEventKind::TaskRunSent, Uuid::new_v4(), Utc::now());
    write_group(&observer, &[event]).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let sequencer = FeedSequencerLoop {
        pool: Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4)),
        log: StatementLog::Info,
        pump: open_pools_with_held_pump_for_test_url(fx.pool.url()),
        telemetry: WorkerTelemetry::Off,
    };
    let stop = CancellationToken::new();
    let turns = sequencer.run_turns(stop.clone());
    let watched = async {
        let bound = Instant::now() + Duration::from_secs(30);
        // The look after the move ends the turn that would have read the counts.
        while pending_groups(&observer).await > 0 || times_run(&capture, LOOK) < 3 {
            assert!(Instant::now() < bound, "the group did not move");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop.cancel();
    };
    tokio::join!(turns, watched);
    assert_eq!(times_run(&capture, SEQUENCE), 1);
    assert_eq!(times_run(&capture, "feed_loop_count_heads"), 0);
}
