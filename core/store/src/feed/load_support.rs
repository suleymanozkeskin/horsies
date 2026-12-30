//! The writer load and the feed checks of the concurrency test and the fault
//! tests: parallel writers (one send; a transaction of two statements; a send
//! that rolls back), sequencers, a reader, and the checks of the order proof.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use tokio_postgres::Client;
use uuid::Uuid;

use super::packed::decode_group;
use super::position::FeedPosition;
use super::reader::{
    read_feed, register_reader, Doorbell, FeedMaxLag, FeedPositionSaves, FeedRead, FeedReadContext,
    FeedReadRequest, FeedReaderName, FeedStart,
};
use super::sequencer::{sequence_once, SequenceBatch, SequenceScope, SequencerOutcome};
use super::support::{event_of, send_plain_on, write_group};
use crate::broker::core_rows::StatementLog;
use perennial_core_db::db::CorePool;
use perennial_core_model::events::feed_codes::FeedEventKind;

/// The writers of a load run and what each does.
#[derive(Debug, Clone, Copy)]
pub struct LoadPlan {
    pub writers: usize,
    pub iterations_per_writer: usize,
}

/// A transaction of two statements: a group of three task runs sent, then a
/// group of one workflow run event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwoStatementWrite {
    pub sends: [Uuid; 3],
    pub marker: Uuid,
}

/// What the writers committed and what they rolled back.
#[derive(Debug, Default, Clone)]
pub struct WrittenFacts {
    pub committed_sends: Vec<Uuid>,
    pub two_statement: Vec<TwoStatementWrite>,
    pub rolled_back: Vec<Uuid>,
}

impl WrittenFacts {
    fn merge(&mut self, other: WrittenFacts) {
        self.committed_sends.extend(other.committed_sends);
        self.two_statement.extend(other.two_statement);
        self.rolled_back.extend(other.rolled_back);
    }

    /// The count of groups the committed writes made.
    pub fn committed_groups(&self) -> usize {
        self.committed_sends.len() + 2 * self.two_statement.len()
    }
}

/// The kind of one writer iteration, by its place in a cycle of nine:
/// five sends, three transactions of two statements, one rollback.
enum Step {
    Send,
    TwoStatements,
    RolledBack,
}

fn step_of(iteration: usize) -> Step {
    match iteration % 9 {
        0..=4 => Step::Send,
        5..=7 => Step::TwoStatements,
        _ => Step::RolledBack,
    }
}

async fn run_one_writer(
    core: &CorePool,
    class: i16,
    mut client: Client,
    index: usize,
    iterations: usize,
) -> WrittenFacts {
    let mut facts = WrittenFacts::default();
    for iteration in 0..iterations {
        match step_of(iteration + index) {
            Step::Send => {
                let tag = format!("w{index}-{iteration}");
                facts
                    .committed_sends
                    .push(send_plain_on(core, class, &tag).await);
            }
            Step::TwoStatements => {
                let sends = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
                let marker = Uuid::new_v4();
                let tx = client.transaction().await.expect("begin");
                let sent: Vec<_> = sends
                    .iter()
                    .map(|id| event_of(FeedEventKind::TaskRunSent, *id, Utc::now()))
                    .collect();
                write_group(&tx, &sent).await;
                write_group(
                    &tx,
                    &[event_of(
                        FeedEventKind::WorkflowRunEvent,
                        marker,
                        Utc::now(),
                    )],
                )
                .await;
                tx.commit().await.expect("commit");
                facts
                    .two_statement
                    .push(TwoStatementWrite { sends, marker });
            }
            Step::RolledBack => {
                let id = Uuid::new_v4();
                let tx = client.transaction().await.expect("begin");
                write_group(&tx, &[event_of(FeedEventKind::TaskRunSent, id, Utc::now())]).await;
                tx.rollback().await.expect("rollback");
                facts.rolled_back.push(id);
            }
        }
    }
    facts
}

/// Runs the writers of `plan` at the same time and returns what they wrote.
pub async fn run_writers(core: &CorePool, class: i16, url: &str, plan: LoadPlan) -> WrittenFacts {
    let mut clients = Vec::with_capacity(plan.writers);
    for _ in 0..plan.writers {
        clients.push(crate::test_support::connect(url).await);
    }
    let runs = clients.into_iter().enumerate().map(|(index, client)| {
        run_one_writer(core, class, client, index, plan.iterations_per_writer)
    });
    let mut all = WrittenFacts::default();
    for facts in futures::future::join_all(runs).await {
        all.merge(facts);
    }
    all
}

/// Runs sequencer transactions every `pause` until `done`; returns the groups
/// that this sequencer moved. A sequencer that finds another one running moves
/// none and goes on.
pub async fn sequencer_loop(core: &CorePool, done: &AtomicBool, pause: Duration) -> u64 {
    let mut moved = 0_u64;
    while !done.load(Ordering::Acquire) {
        match sequence_once(
            core,
            StatementLog::Off,
            SequenceBatch::DESIGN,
            SequenceScope::FromTheLastPass,
            None,
        )
        .await
        {
            Ok(SequencerOutcome::Moved { groups, .. }) => moved += u64::from(groups),
            Ok(
                SequencerOutcome::NothingInThisPart
                | SequencerOutcome::NothingPending
                | SequencerOutcome::AnotherSequencerRuns
                | SequencerOutcome::CounterRowMissing,
            ) => {}
            Err(error) => panic!("a sequencer failed under load: {error}"),
        }
        tokio::time::sleep(pause).await;
    }
    moved
}

/// One window that the reader read: the `after` it passed and the positions
/// of its groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowTrace {
    pub after: i64,
    pub positions: Vec<i64>,
}

/// Registers a reader after `start_after` (a repeat finds it registered) and
/// reads until `done`, then until the feed is empty twice. Returns every window
/// in order.
pub async fn reader_loop(
    core: &CorePool,
    done: &AtomicBool,
    pause: Duration,
    start_after: FeedPosition,
) -> Vec<WindowTrace> {
    let name = FeedReaderName::parse("load-reader").expect("a name");
    let lag = FeedMaxLag::new(Duration::from_secs(3_600)).expect("a lag");
    let _registered = register_reader(
        core,
        StatementLog::Off,
        &name,
        FeedStart::After(start_after),
        lag,
    )
    .await
    .expect("register the load reader");
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::PollOnly,
    };
    let mut after = start_after;
    let mut trace = Vec::new();
    let mut finished_once = false;
    loop {
        let request = FeedReadRequest {
            name: &name,
            after,
            max_wait: Duration::ZERO,
            good_reads: crate::broker::good_reads::GoodReads::default(),
        };
        match read_feed(&context, &request)
            .await
            .expect("the load reader reads")
        {
            FeedRead::Window {
                events,
                last_position,
            } => {
                let mut positions: Vec<i64> =
                    events.iter().map(|item| item.position.group()).collect();
                positions.dedup();
                trace.push(WindowTrace {
                    after: after.group(),
                    positions,
                });
                after = last_position;
            }
            FeedRead::Empty { .. } => {
                if done.load(Ordering::Acquire) {
                    if finished_once {
                        return trace;
                    }
                    finished_once = true;
                }
                tokio::time::sleep(pause).await;
            }
        }
    }
}

/// What the feed holds, read once for the checks.
struct FeedShape {
    positions: Vec<i64>,
    xact_positions: BTreeMap<i64, Vec<i64>>,
    sent_subjects: Vec<Uuid>,
    kind_8_after_sends: BTreeMap<Uuid, i64>,
    group_of_send: BTreeMap<Uuid, i64>,
    size_of_group: BTreeMap<i64, usize>,
    xact_of_group: BTreeMap<i64, i64>,
}

async fn read_feed_shape(client: &Client) -> FeedShape {
    let rows = client
        .query(
            "SELECT position, xact_id, event_count, events FROM perennial.perennial_feed_events ORDER BY position",
            &[],
        )
        .await
        .expect("read the feed");
    let mut positions = Vec::new();
    let mut xact_positions: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    let mut sent_subjects: Vec<Uuid> = Vec::new();
    let mut kind_8_after_sends: BTreeMap<Uuid, i64> = BTreeMap::new();
    let mut group_of_send: BTreeMap<Uuid, i64> = BTreeMap::new();
    let mut size_of_group: BTreeMap<i64, usize> = BTreeMap::new();
    let mut xact_of_group: BTreeMap<i64, i64> = BTreeMap::new();
    for row in &rows {
        let position: i64 = row.get(0);
        let xact: i64 = row.get(1);
        let count: i16 = row.get(2);
        let bytes: Vec<u8> = row.get(3);
        let events = decode_group(&bytes, count).expect("a group decodes");
        positions.push(position);
        xact_positions.entry(xact).or_default().push(position);
        size_of_group.insert(position, events.len());
        xact_of_group.insert(position, xact);
        for event in &events {
            match (event.kind, event.subject) {
                (FeedEventKind::TaskRunSent, Some(subject)) => {
                    sent_subjects.push(subject);
                    group_of_send.insert(subject, position);
                }
                (FeedEventKind::WorkflowRunEvent, Some(subject)) => {
                    kind_8_after_sends.insert(subject, position);
                }
                (_, _) => {}
            }
        }
    }
    FeedShape {
        positions,
        xact_positions,
        sent_subjects,
        kind_8_after_sends,
        group_of_send,
        size_of_group,
        xact_of_group,
    }
}

/// The checks of the order proof, after the writers finished and the feed was
/// sequenced and read until empty.
///
/// - C1: the positions are dense from 1.
/// - C2: the groups of each writing transaction are contiguous.
/// - C3: every committed task run is in exactly one sent event, and no run of
///   a rolled back write is in the feed.
/// - C4: a transaction of two statements has its two groups at consecutive
///   positions, in statement order.
/// - C5: the reader read every position exactly once, and every window started
///   at the end of the one before with no hole.
pub async fn check_feed_order(client: &Client, written: &WrittenFacts, trace: &[WindowTrace]) {
    let shape = read_feed_shape(client).await;
    check_dense_and_contiguous(&shape);
    check_sent_events(written, &shape);
    check_reader_trace(&shape, trace);
}

/// C1 and C2.
fn check_dense_and_contiguous(shape: &FeedShape) {
    let count = i64::try_from(shape.positions.len()).expect("a count");
    assert_eq!(
        shape.positions,
        (1..=count).collect::<Vec<_>>(),
        "C1: the positions are dense from 1"
    );
    for (xact, group_positions) in &shape.xact_positions {
        let first = group_positions[0];
        let contiguous = group_positions
            .iter()
            .enumerate()
            .all(|(index, position)| *position == first + i64::try_from(index).expect("an index"));
        assert!(
            contiguous,
            "C2: the groups of transaction {xact} are not contiguous: {group_positions:?}"
        );
    }
}

/// C3 and C4.
fn check_sent_events(written: &WrittenFacts, shape: &FeedShape) {
    let expected: BTreeSet<Uuid> = written
        .committed_sends
        .iter()
        .copied()
        .chain(written.two_statement.iter().flat_map(|write| write.sends))
        .collect();
    let seen_set: BTreeSet<Uuid> = shape.sent_subjects.iter().copied().collect();
    assert_eq!(
        shape.sent_subjects.len(),
        seen_set.len(),
        "C3: a task run is in more than one sent event"
    );
    assert_eq!(
        seen_set, expected,
        "C3: the sent events are the committed sends"
    );
    let rolled_back: HashSet<Uuid> = written.rolled_back.iter().copied().collect();
    assert!(
        seen_set.iter().all(|id| !rolled_back.contains(id)),
        "C3: an event of a rolled back write"
    );
    for write in &written.two_statement {
        let marker_at = shape.kind_8_after_sends[&write.marker];
        let sends_at = shape.group_of_send[&write.sends[0]];
        assert_eq!(
            marker_at,
            sends_at + 1,
            "C4: the two groups are consecutive, sends first"
        );
        assert_eq!(shape.size_of_group[&sends_at], 3);
        assert_eq!(shape.size_of_group[&marker_at], 1);
        assert_eq!(
            shape.xact_of_group[&sends_at],
            shape.xact_of_group[&marker_at]
        );
    }
}

/// C5.
fn check_reader_trace(shape: &FeedShape, trace: &[WindowTrace]) {
    let mut read_positions: Vec<i64> = Vec::new();
    for window in trace {
        let first = window
            .positions
            .first()
            .copied()
            .expect("a window has a group");
        assert_eq!(
            first,
            window.after + 1,
            "C5: a window starts at the end of the one before"
        );
        let consecutive = window
            .positions
            .iter()
            .enumerate()
            .all(|(index, position)| *position == first + i64::try_from(index).expect("an index"));
        assert!(
            consecutive,
            "C5: a window has a hole: {:?}",
            window.positions
        );
        read_positions.extend(&window.positions);
    }
    assert_eq!(
        read_positions, shape.positions,
        "C5: every position was read exactly once"
    );
}
