//! The stored times of a workflow run follow the order of its lock: every path
//! that takes the run lock reads the time of its rows after it holds the lock.
//!
//! A test holds the lock in a session of its own and runs one production path.
//! Each time the path waits for the lock (a turn of the path), the test queues
//! its next hold behind the path, reads the database clock, and releases the
//! lock. The transaction of the turn began before that read. So a time that
//! the turn took from the start of its transaction is before the read, and a
//! time that it read under the lock is not. The test sees each wait in
//! `pg_stat_activity`: no result depends on a sleep.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod attempts;
mod commands;
mod durable_calls;
mod wake_ups;

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::task::{JoinError, JoinHandle};
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{wait_until_blocked_by, Holder, LockWait};
use super::support::{caller_signal, durable};
use perennial_core_durable::durable::{DurableBodyError, DurableContext, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    retrying_task_options, DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::quarantine::{CodePlace, QuarantineDetail};
use perennial_core_store::workflow_engine::signals::{send_signal, SignalDedup};

/// The durable function whose runs the tests hold: versions 1 and 2.
const HELD: &str = "dur.held";
/// The durable function that [`HELD`] signals, commands and starts.
const PEER: &str = "dur.peer";
/// The signal of [`HELD`] and [`PEER`].
const GO: &str = "go";
/// The published value of [`HELD`].
const PROGRESS: &str = "progress";
/// The database step task of [`HELD`].
const DATABASE_STEP: &str = "db.write";
/// A graph with a task node, then a sleep node beside a child node.
const GRAPH: &str = "wf.held";
/// The error code that a step of the task `t.a` retries, one time.
const RETRIED_CODE: &str = "TEMP_ERR";
/// The length of the sleeps and end windows of the tests.
const HOUR: Duration = Duration::from_secs(3_600);

/// The names of the event kinds in [`STORED_TIMES`].
const STATE_CHANGE: &str = "event kind 1 ";
const QUARANTINED: &str = "event kind 2 ";
const STEP_CHANGE: &str = "event kind 3 ";
const COMMAND_WITHOUT_STATE_CHANGE: &str = "event kind 7 ";
const VERSION_MOVE_REFUSED: &str = "event kind 8 ";
const VERSION_MOVED: &str = "event kind 9 ";
const SIGNAL_CONSUMED: &str = "event kind 11 ";

/// One stored time: the fact that it belongs to, and the time.
type StoredTime = (String, DateTime<Utc>);

/// Every time that the rows of the run `$1` hold as a fact: of the run, its
/// events, signals, replies, wake-ups, steps, outcomes, published values,
/// quarantine and commands, and of its step tasks, end hooks, step attempts
/// and children. A due time and a deadline are plans, not facts: they are not
/// read.
const STORED_TIMES: &str = "SELECT fact, at FROM ( \
        SELECT 'run ' || t.name, t.at FROM perennial.perennial_workflow_runs r, \
               LATERAL (VALUES ('wake_up_began_at', r.wake_up_began_at), ('quarantined_at', r.quarantined_at), \
                               ('ending_started_at', r.ending_started_at), ('ended_at', r.ended_at)) t(name, at) \
        WHERE r.id = $1 \
        UNION ALL SELECT 'event kind ' || kind || ' seq ' || seq, at \
        FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'signal ' || signal_seq, arrived_at \
        FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'reply to signal ' || signal_seq, replied_at \
        FROM perennial.perennial_workflow_run_signal_replies WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'wake-up record ' || wake_up_generation, ended_at \
        FROM perennial.perennial_workflow_run_wake_ups WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'step ' || t.name || ' ' || s.step_seq, t.at FROM perennial.perennial_workflow_run_steps s, \
               LATERAL (VALUES ('recorded_at', s.recorded_at), ('started_at', s.started_at), ('ended_at', s.ended_at), \
                               ('inline_attempt_began_at', s.inline_attempt_began_at)) t(name, at) \
        WHERE s.workflow_run_id = $1 \
        UNION ALL SELECT 'outcome of step ' || step_seq, recorded_at \
        FROM perennial.perennial_workflow_run_step_outcomes WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'published value ' || publish_count, set_at \
        FROM perennial.perennial_workflow_run_published_values WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'quarantine row ' || quarantine_event_seq, quarantined_at \
        FROM perennial.perennial_workflow_run_quarantines WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'command row kind ' || kind || ' id ' || command_id, applied_at \
        FROM perennial.perennial_operator_commands WHERE subject_id = $1 \
        UNION ALL SELECT 'attempt entry ' || t.name || ' ' || q.task_run_id, t.at \
        FROM perennial.perennial_attempt_queue q, \
             LATERAL (VALUES ('begun_at', q.begun_at), ('parked_at', q.parked_at), \
                             ('stop_requested_at', q.stop_requested_at)) t(name, at) \
        WHERE q.workflow_run_id = $1 \
        UNION ALL SELECT 'task end ' || e.task_run_id, e.ended_at FROM perennial.perennial_task_run_ends e \
        JOIN perennial.perennial_task_runs r ON r.id = e.task_run_id WHERE r.workflow_run_id = $1 \
        UNION ALL SELECT 'superseded attempt ' || a.attempt || ' of ' || a.task_run_id, a.ended_at \
        FROM perennial.perennial_task_run_superseded_attempts a \
        JOIN perennial.perennial_task_runs r ON r.id = a.task_run_id WHERE r.workflow_run_id = $1 \
        UNION ALL SELECT CASE WHEN origin IN (5, 6) THEN 'end hook ' ELSE 'step task ' END || id, sent_at \
        FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 \
        UNION ALL SELECT 'child start ' || id, started_at \
        FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1 \
    ) stored(fact, at) WHERE at IS NOT NULL";

async fn stored_times(observer: &Client, run: Uuid) -> BTreeSet<StoredTime> {
    observer
        .query(STORED_TIMES, &[&run])
        .await
        .expect("read the stored times of a run")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

async fn database_clock(observer: &Client) -> DateTime<Utc> {
    observer
        .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
        .await
        .expect("read the database clock")
        .get(0)
}

/// The turns of a path that a [`Stepper`] saw: the facts that the path wrote
/// under the lock, and each time that it did not read under the lock.
struct LockedWrites {
    facts: Vec<String>,
    before_the_lock: Vec<String>,
}

impl LockedWrites {
    /// The start of a body that runs before the run lock is no time of a write:
    /// the names in `body_starts` leave the check.
    fn without_the_body_starts(mut self, body_starts: &[&str]) -> Self {
        self.before_the_lock.retain(|line| {
            !body_starts
                .iter()
                .any(|name| line.trim_start().starts_with(name))
        });
        self
    }

    /// Every time of `path` was read under the run lock, and `path` wrote a
    /// fact of each name in `expected`: the test reached the write.
    fn assert_under_the_lock(&self, path: &str, expected: &[&str]) {
        assert!(
            self.before_the_lock.is_empty(),
            "{path}: {} times are from before the run lock:\n{}",
            self.before_the_lock.len(),
            self.before_the_lock.join("\n")
        );
        for name in expected {
            assert!(
                self.facts.iter().any(|fact| fact.starts_with(name)),
                "{path} wrote no `{name}`: {:?}",
                self.facts
            );
        }
    }
}

/// The run whose lock a test holds, and the run whose stored times it reads.
/// They differ for an end of a child: it takes the lock of its parent, and the
/// parent reads the end time in the child's rows.
#[derive(Clone, Copy)]
struct HeldRun {
    lock_of: Uuid,
    times_of: Uuid,
}

/// The holds of the lock of one run around the turns of a path.
struct Stepper<'h> {
    h: &'h GraphTestHarness,
    run: HeldRun,
    observer: Client,
    seen: BTreeSet<StoredTime>,
    released_at: Option<DateTime<Utc>>,
    writes: LockedWrites,
}

impl<'h> Stepper<'h> {
    async fn new(h: &'h GraphTestHarness, run: HeldRun) -> Self {
        let observer = h.db.connect().await;
        let seen = stored_times(&observer, run.times_of).await;
        Self {
            h,
            run,
            observer,
            seen,
            released_at: None,
            writes: LockedWrites {
                facts: Vec::new(),
                before_the_lock: Vec::new(),
            },
        }
    }

    /// A new session whose transaction holds the lock, or waits for it behind
    /// the sessions that asked first.
    async fn hold(&self) -> JoinHandle<Holder> {
        let holder = Holder::connect(self.h.db.url()).await;
        holder.begin().await;
        let run = self.run.lock_of;
        tokio::spawn(async move {
            holder.lock_run_exclusive(run).await;
            holder
        })
    }

    /// Reads what the last turn of the path committed, against the clock that
    /// the test read right before it let that turn have the lock.
    async fn read_the_last_turn(&mut self) {
        let stored = stored_times(&self.observer, self.run.times_of).await;
        for (fact, at) in stored.difference(&self.seen) {
            match self.released_at {
                Some(released_at) if *at >= released_at => {}
                Some(released_at) => self.writes.before_the_lock.push(format!(
                    "  {fact}: {} us before the lock",
                    (released_at - at).num_microseconds().unwrap_or(i64::MAX)
                )),
                None => self
                    .writes
                    .before_the_lock
                    .push(format!("  {fact}: written before the first turn")),
            }
            self.writes.facts.push(fact.clone());
        }
        self.seen = stored;
    }

    /// Lets the path, which waits for `gate`, have the lock for one turn. The
    /// next hold waits behind the path, so it has the lock right after the turn.
    async fn let_one_turn_pass(&mut self, gate: Holder, path: i32) -> JoinHandle<Holder> {
        self.read_the_last_turn().await;
        let next = self.hold().await;
        let _queued = wait_until_blocked_by(&self.observer, path, LockWait::Advisory).await;
        self.released_at = Some(database_clock(&self.observer).await);
        gate.rollback().await;
        next
    }

    /// The events of the run in the order in which they were written have times
    /// that never go back: rows of one operation agree on one time.
    async fn assert_history_in_write_order(&self) {
        let times: Vec<(i64, i16, DateTime<Utc>)> = self
            .observer
            .query(
                "SELECT seq, kind, at FROM perennial.perennial_workflow_run_events \
                 WHERE workflow_run_id = $1 ORDER BY seq",
                &[&self.run.times_of],
            )
            .await
            .expect("read the events")
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect();
        for pair in times.windows(2) {
            let [earlier, later] = pair else { continue };
            assert!(
                earlier.2 <= later.2,
                "event {} (kind {}) at {} was written before event {} (kind {}) at {}",
                earlier.0,
                earlier.1,
                earlier.2,
                later.0,
                later.1,
                later.2
            );
        }
    }
}

/// Runs `path` with the lock of `run` held at each of its turns. Answers what
/// the path gave, and what it wrote under the lock.
async fn step_through_the_run_lock<T>(
    h: &GraphTestHarness,
    run: Uuid,
    path: impl Future<Output = T>,
) -> (T, LockedWrites) {
    let run = HeldRun {
        lock_of: run,
        times_of: run,
    };
    step_through_the_lock_of(h, run, path).await
}

/// Where a path is while the test holds the lock.
enum PathStep<T> {
    /// The backend of the path waits for the lock.
    Waits(i32),
    Ended(T),
}

/// As [`step_through_the_run_lock`], for a path that writes the times of one
/// run under the lock of another.
async fn step_through_the_lock_of<T>(
    h: &GraphTestHarness,
    run: HeldRun,
    path: impl Future<Output = T>,
) -> (T, LockedWrites) {
    // Boxed: the future of a wake-up is large, and a debug build keeps a stack
    // slot for it in this frame.
    let mut path = Box::pin(path);
    let mut stepper = Stepper::new(h, run).await;
    let mut gate = holds_the_lock(stepper.hold().await.await);
    let answer = loop {
        let step = tokio::select! {
            answer = &mut path => PathStep::Ended(answer),
            waiter = wait_until_blocked_by(&stepper.observer, gate.pid(), LockWait::Advisory) => {
                PathStep::Waits(waiter)
            }
        };
        let mut next = match step {
            PathStep::Waits(waiter) => stepper.let_one_turn_pass(gate, waiter).await,
            PathStep::Ended(answer) => break answer,
        };
        // The turn runs. The next hold has the lock as soon as the turn ends.
        tokio::select! {
            biased;
            answer = &mut path => {
                gate = holds_the_lock(next.await);
                break answer;
            }
            holder = &mut next => gate = holds_the_lock(holder),
        }
    };
    gate.rollback().await;
    stepper.read_the_last_turn().await;
    stepper.assert_history_in_write_order().await;
    (answer, stepper.writes)
}

/// The session of a hold that has the lock.
fn holds_the_lock(holder: Result<Holder, JoinError>) -> Holder {
    holder.expect("a session of the test takes the run lock")
}

/// Runs the next wake-up of [`HELD`] with `body` as its code through the held
/// lock: every time that it writes, `expected` among them, is from under the
/// lock.
async fn turn_under_the_lock<F>(
    h: &GraphTestHarness,
    run: Uuid,
    path: &str,
    expected: &[&str],
    body: F,
) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    // Boxed: as in `step_through_the_lock_of`.
    let turn = Box::pin(h.durable_turn_of(HELD, body));
    let (report, writes) = step_through_the_run_lock(h, run, turn).await;
    writes.assert_under_the_lock(path, expected);
    report.outcome
}

/// As [`turn_under_the_lock`], for a turn whose database step runs its body
/// before it takes the lock: the start times of the body are the true ones.
async fn turn_with_a_body_before_the_lock<F>(
    h: &GraphTestHarness,
    run: Uuid,
    path: &str,
    expected: &[&str],
    body: F,
) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let turn = Box::pin(h.durable_turn_of(HELD, body));
    let (report, writes) = step_through_the_run_lock(h, run, turn).await;
    writes
        .without_the_body_starts(&["step started_at ", "step task "])
        .assert_under_the_lock(path, expected);
    report.outcome
}

/// Sends [`GO`] to `run` of [`HELD`] with no hold of its lock.
async fn go_arrives(h: &GraphTestHarness, run: Uuid) {
    let signal = caller_signal(h, run, HELD, GO, SignalDedup::ByRequestId);
    let _accepted = send_signal(&h.pool, StatementLog::Off, None, None, &signal)
        .await
        .expect("the signal is accepted");
}

/// A code that raises: its run is quarantined.
fn raises(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            "a test raises",
        )))
    })
}

/// [`HELD`] (two versions), [`PEER`] and [`GRAPH`].
async fn fixture() -> GraphTestHarness {
    let held = |version| {
        let mut held = durable(HELD)
            .with_signal(GO, 4)
            .with_published_value(PROGRESS);
        held.version = version;
        held
    };
    let cfg = HarnessConfig::default()
        .with_task_options("t.a", retrying_task_options(2, &[RETRIED_CODE]))
        .with_database_step_task(DATABASE_STEP)
        .with_workflow(held(1))
        .with_workflow(held(2))
        .with_workflow(durable(PEER).with_signal(GO, 4))
        .with_workflow(WorkflowSpecConfig::graph(GRAPH))
        .observing_all_definitions();
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_| Ok(task_then_sleep_beside_a_child()));
    h
}

/// The graph of [`GRAPH`]. Its last nodes are a sleep and a child, and it has
/// no output.
fn task_then_sleep_beside_a_child() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "work", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::sleep(
                2,
                "nap",
                GraphTimerTarget::after_duration(HOUR),
                vec![GraphEdge::succeeded(1)],
            ),
            GraphNodeSpec::child(
                3,
                "branch",
                GraphChildNodeSpec {
                    when_parent_ends: ChildAtParentEnd::KeepRunning,
                    ..GraphChildNodeSpec::new(PEER)
                },
                vec![GraphEdge::succeeded(1)],
            ),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2), GraphEdge::succeeded(3)]),
    }
}
