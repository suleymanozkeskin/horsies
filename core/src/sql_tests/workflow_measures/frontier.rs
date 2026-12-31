//! The frontier of a recorded send (step kind 18): the synchronous
//! transaction that writes the step, its outcome, the sent task run and its
//! entry. One durable function body records its sends one after another;
//! each send is one frontier transaction.
//!
//! A window opens in the body before its first send and closes after its
//! last: its WAL is the frontiers' alone. The SQL time of the window's turns
//! less that of the same turns with no send is the frontiers' SQL time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::sync::Barrier;
use tokio_postgres::Client;

use super::support::{
    close_setup_pool, counters_when_alone, install_window_reads, print_measure, wal_parts,
    wal_position, wal_work, DatabaseCounters, HARNESS_KEPT_SESSIONS,
};
use perennial_core_durable::durable::recorded_calls::RecordedSend;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::history::enqueue::TaskSendItem;

/// The durable function that records the sends.
const SENDER: &str = "dur.measure.sender";
/// The task that each send makes a run of.
const SENT_TASK: &str = "t.echo";
/// The characters of the JSON string that each send carries: with its quotes
/// and the codec header the stored input is 200 bytes, as the reference
/// frontier's.
const SENT_INPUT_CHARS: usize = 197;
/// The sends of the one-session window.
const ONE_SESSION_SENDS: u32 = 2_000;
/// The sessions of the concurrent window.
const CONCURRENT_SESSIONS: usize = 4;
/// The sends of each session of the concurrent window.
const CONCURRENT_SESSION_SENDS: u32 = 1_000;
/// The step bound of a segment, above the sends of one turn.
const SEGMENT_STEPS: i32 = 10_000;
/// The time limit of a measured turn.
const TURN_TIME_LIMIT: Duration = Duration::from_secs(600);

async fn sender_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig {
            form: WorkflowForm::DurableFunction,
            ..WorkflowSpecConfig::graph(SENDER)
        })
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

/// A WAL position and the client clock at one edge of a window.
#[derive(Debug, Clone)]
struct Mark {
    lsn: String,
    at: Instant,
}

/// The edges of a window that the bodies of its sessions share: every body
/// waits for the others at each edge, and one of them reads the edge.
struct Marks {
    observer: Arc<Client>,
    sessions: Barrier,
    first: Mutex<Option<Mark>>,
    last: Mutex<Option<Mark>>,
}

impl Marks {
    fn new(observer: Arc<Client>, sessions: usize) -> Self {
        Self {
            observer,
            sessions: Barrier::new(sessions),
            first: Mutex::new(None),
            last: Mutex::new(None),
        }
    }

    async fn open(&self) {
        if self.sessions.wait().await.is_leader() {
            let lsn = wal_position(&self.observer).await;
            let mark = Mark {
                lsn,
                at: Instant::now(),
            };
            *self.first.lock().unwrap_or_else(PoisonError::into_inner) = Some(mark);
        }
        let _every_session_open = self.sessions.wait().await;
    }

    async fn close(&self) {
        if self.sessions.wait().await.is_leader() {
            let at = Instant::now();
            let lsn = wal_position(&self.observer).await;
            *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(Mark { lsn, at });
        }
    }

    fn edges(&self) -> (Mark, Mark) {
        let first = self.first.lock().unwrap_or_else(PoisonError::into_inner);
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        (
            first.clone().expect("the window opened"),
            last.clone().expect("the window closed"),
        )
    }
}

/// A body that records `count` sends of `item` between the window's edges.
fn sends(
    count: u32,
    item: TaskSendItem,
    marks: Arc<Marks>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send + 'static {
    move |ctx| {
        Box::pin(async move {
            marks.open().await;
            for _ in 0..count {
                let sent = ctx.send(item.clone()).await?;
                assert!(
                    matches!(sent, RecordedSend::Sent { .. }),
                    "each send makes its task run: {sent:?}"
                );
            }
            marks.close().await;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The turns of one window: `sessions` runs, each with `sends` sends.
#[derive(Debug, Clone, Copy)]
struct TurnSet {
    sessions: usize,
    sends: u32,
}

/// What one window measured.
struct TurnWindow {
    first: Mark,
    last: Mark,
    before: DatabaseCounters,
    after: DatabaseCounters,
}

/// Starts and begins `set.sessions` runs, then runs their turns at once on a
/// new pool between two counter reads.
async fn run_turn_set(
    h: &mut GraphTestHarness,
    observer: &Arc<Client>,
    set: TurnSet,
) -> TurnWindow {
    let mut begun = Vec::with_capacity(set.sessions);
    for _ in 0..set.sessions {
        let _run = h.start_graph(SENDER, 1, b"{}").await;
        begun.push(h.begin_next_wake_up_of(SENDER).await);
    }
    close_setup_pool(h);
    let before = counters_when_alone(h.db.url(), HARNESS_KEPT_SESSIONS).await;
    let marks = Arc::new(Marks::new(Arc::clone(observer), set.sessions));
    let pool = Arc::new(core_pool_for_test_url(h.db.url()));
    let options = DurableRunOptions {
        max_steps_per_segment: SEGMENT_STEPS,
        wake_up_time_limit: TURN_TIME_LIMIT,
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let input = format!("\"{}\"", "c".repeat(SENT_INPUT_CHARS)).into_bytes();
    let item = TaskSendItem::new(SENT_TASK, h.task_class_id, input);
    let turns: Vec<_> = begun
        .into_iter()
        .map(|wake_up| {
            let (pool, options) = (Arc::clone(&pool), options.clone());
            let body = sends(set.sends, item.clone(), Arc::clone(&marks));
            tokio::spawn(async move {
                run_durable_wake_up(pool, StatementLog::Off, &wake_up, &options, body).await
            })
        })
        .collect();
    for turn in turns {
        let report = turn
            .await
            .expect("the turn's task")
            .expect("a durable wake-up");
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
            "each turn records its sends and completes: {:?}",
            report.outcome
        );
    }
    pool.close();
    drop(pool);
    let after = counters_when_alone(h.db.url(), HARNESS_KEPT_SESSIONS).await;
    let (first, last) = marks.edges();
    TurnWindow {
        first,
        last,
        before,
        after,
    }
}

async fn sent_task_runs(observer: &Client) -> i64 {
    observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE origin = 7 AND sent_by_step_seq IS NOT NULL",
            &[],
        )
        .await
        .expect("count the sent task runs")
        .get(0)
}

async fn measure_frontiers(sessions: usize, sends_per_session: u32) {
    let mut h = sender_fixture().await;
    let observer = Arc::new(h.db.connect().await);
    install_window_reads(&observer).await;
    let empty = run_turn_set(&mut h, &observer, TurnSet { sessions, sends: 0 }).await;
    let measured = run_turn_set(
        &mut h,
        &observer,
        TurnSet {
            sessions,
            sends: sends_per_session,
        },
    )
    .await;
    let frontier_count =
        i64::from(sends_per_session) * i64::try_from(sessions).expect("a session count");
    assert_eq!(sent_task_runs(&observer).await, frontier_count);
    let frontiers = frontier_count as f64;
    let wal = wal_work(&observer, &measured.first.lsn, &measured.last.lsn).await;
    let wall_ms = measured
        .last
        .at
        .duration_since(measured.first.at)
        .as_secs_f64()
        * 1_000.0;
    let turns = measured.before.until(&measured.after);
    let empty_turns = empty.before.until(&empty.after);
    let sql_ms = (measured.after.active_ms - measured.before.active_ms)
        - (empty.after.active_ms - empty.before.active_ms);
    print_measure(&json!({
        "measure": "frontier_of_a_recorded_send",
        "side": "core",
        "sessions": sessions,
        "sends_per_session": sends_per_session,
        "wall_ms_per_frontier": wall_ms / frontiers,
        "frontiers_per_s": frontiers * 1_000.0 / wall_ms,
        "sql_ms_per_frontier": sql_ms / frontiers,
        "wal": wal.per_unit(frontiers),
        "wal_parts": wal_parts(&observer, &measured.first.lsn, &measured.last.lsn).await,
        "turns": turns,
        "turns_with_no_send": empty_turns,
    }));
    h.teardown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn one_session_records_two_thousand_sends_each_in_its_own_frontier() {
    measure_frontiers(1, ONE_SESSION_SENDS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn four_sessions_record_one_thousand_sends_each_at_the_same_time() {
    measure_frontiers(CONCURRENT_SESSIONS, CONCURRENT_SESSION_SENDS).await;
}
