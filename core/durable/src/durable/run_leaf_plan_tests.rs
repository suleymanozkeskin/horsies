//! The step calls of a durable function read the row of their run in its leaf.
//!
//! The core keeps its statements prepared with a generic plan. A kept statement that
//! reads the parent table `perennial_workflow_runs` locks each leaf of it at each run. The
//! generic plan of such a statement names each leaf, and the plan of a statement that
//! names the leaf of the run has that leaf alone.
//!
//! The inserts of a step call read no row of a run: they take the trace of the run from
//! the wake-up of the call. So the insert of a task run does not name the runs, and the
//! insert of a child run names them once, as the table that it writes.
//!
//! The tests run in a process of their own: a test of the telemetry installs a span sink
//! in its process, and with a sink each transaction reads the facts of its spans too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use super::step_batch_tests::{batch, numbered};
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::queue_plans::assert_no_other_leaf_of_the_runs;
use perennial_core_store::test_support::LogCapture;

const OWN_PROCESS: OwnProcess = OwnProcess::of_module("durable::run_leaf_plan_tests", "rp_");

/// The parent table of the runs. The name of each leaf begins with it, so the text of a
/// statement that reads a run in any form holds it.
const RUNS: &str = "perennial_workflow_runs";

/// The look for an accepted stop, as a statement of its own.
const STOP_LOOK: &str = "durable_frontier_read_stop_accepted";

/// The begin of a new inline step. Its text has the look for an accepted stop.
const INLINE_BEGIN: &str = "durable_inline_begin_new_step";

/// The insert of the task run of one queued step.
const STEP_INSERT: &str = "durable_frontier_insert_step_task_run_with_feed";

/// The insert of the task runs of a batch start.
const GROUP_INSERT: &str = "durable_batch_insert_step_task_runs_with_feed";

/// The insert of a child run. It names [`RUNS`] as the table that it writes.
const CHILD_INSERT: &str = "durable_frontier_insert_child_workflow_run_with_feed";

/// The name and the text of a logged statement.
type LoggedText = (String, String);

/// The logged statements of one step call.
#[derive(Debug)]
struct CallTexts {
    case: &'static str,
    texts: Vec<LoggedText>,
}

impl CallTexts {
    /// The statements that read a row of a run: their text names [`RUNS`] or a leaf of
    /// it, and they are not [`CHILD_INSERT`], which names it as the table that it writes.
    fn reads_of_the_run(&self) -> Vec<LoggedText> {
        self.texts
            .iter()
            .filter(|(name, sql)| sql.contains(RUNS) && name != CHILD_INSERT)
            .cloned()
            .collect()
    }

    /// How many times the text of the statement `name` names [`RUNS`] or a leaf of it;
    /// `None` when the call did not send that statement.
    fn names_of_the_runs_in(&self, name: &str) -> Option<usize> {
        self.texts
            .iter()
            .find(|(logged, _sql)| logged == name)
            .map(|(_name, sql)| sql.matches(RUNS).count())
    }
}

/// The calls of one body with their logged statements.
#[derive(Clone)]
struct CallLog {
    capture: LogCapture,
    calls: Arc<Mutex<Vec<CallTexts>>>,
}

impl CallLog {
    fn of(capture: &LogCapture) -> Self {
        Self {
            capture: capture.clone(),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The number of the events so far: the place before a call.
    fn place(&self) -> usize {
        self.capture.events().len()
    }

    /// Adds the statements since the place `before` as the call `case`.
    fn add_call_since(&self, before: usize, case: &'static str) {
        let mut texts: Vec<LoggedText> = self
            .capture
            .events()
            .into_iter()
            .skip(before)
            .filter(|event| event.target == "perennial.sql")
            .filter_map(|event| {
                let name = event.field("statement")?.to_owned();
                Some((name, event.message))
            })
            .collect();
        texts.sort();
        texts.dedup();
        self.calls
            .lock()
            .expect("the calls")
            .push(CallTexts { case, texts });
    }

    /// The calls so far, in their order.
    fn take_calls(&self) -> Vec<CallTexts> {
        std::mem::take(&mut *self.calls.lock().expect("the calls"))
    }
}

/// The step calls of the test, each with its place in `log`: the start of one queued
/// step, of a child run and of a batch, and an inline step.
async fn every_step_call(
    ctx: &mut DurableContext,
    log: &CallLog,
) -> Result<DurableBodyResult, DurableBodyError> {
    let before = log.place();
    let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
    let _step = ctx.start_task(request).await?;
    log.add_call_since(before, "the start of a queued step");

    let before = log.place();
    let request = DurableChildRequest::new("dur.child", b"{}".to_vec());
    let _child = ctx.start_child(request).await?;
    log.add_call_since(before, "the start of a child run");

    let before = log.place();
    let _steps = ctx.start_tasks(batch(numbered(2), 0)).await?;
    log.add_call_since(before, "a batch start");

    let before = log.place();
    let config = InlineStepConfig::default();
    let _outcome = ctx
        .inline_step(
            "work.inline",
            b"{}".to_vec(),
            config,
            &[],
            |_input| async move { Ok(b"\"done\"".to_vec()) },
        )
        .await?;
    log.add_call_since(before, "an inline step");
    Ok(DurableBodyResult::Yield)
}

/// The statements that each call of [`every_step_call`] must have in its log, among
/// those that read a row of a run.
const EXPECTED: [(&str, &[&str]); 4] = [
    ("the start of a queued step", &[STOP_LOOK]),
    ("the start of a child run", &[STOP_LOOK]),
    ("a batch start", &[STOP_LOOK]),
    ("an inline step", &[INLINE_BEGIN]),
];

/// The insert of each call that starts a row, and how many times its text names
/// [`RUNS`]: the insert of a task run never, and the insert of a child run once, as the
/// table that it writes.
const INSERTS: [(&str, &str, usize); 3] = [
    ("the start of a queued step", STEP_INSERT, 0),
    ("the start of a child run", CHILD_INSERT, 1),
    ("a batch start", GROUP_INSERT, 0),
];

#[test]
fn the_plans_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// The plan of each statement of a step call that names the runs has the leaf of the run
/// and no other leaf of the runs. A statement whose text does not name the runs has no
/// leaf of them in its plan, so it is left out.
#[tokio::test]
async fn no_statement_of_a_step_call_names_another_leaf_of_the_runs() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let log = CallLog::of(&capture);
    let in_body = log.clone();

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Info,
        &begun,
        &long_wake_up(&fx),
        move |ctx| Box::pin(async move { every_step_call(ctx, &in_body).await }),
    )
    .await
    .expect("the turn runs");

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Yield { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(capture.events_past_bound(), 0, "the capture holds them all");
    let calls = log.take_calls();
    let cases: Vec<&str> = calls.iter().map(|call| call.case).collect();
    assert_eq!(cases, EXPECTED.map(|(case, _statements)| case));
    let client = fx.db.connect().await;
    for (call, (_case, statements)) in calls.iter().zip(EXPECTED) {
        let reads = call.reads_of_the_run();
        for statement in statements {
            assert!(
                reads.iter().any(|(name, _sql)| name == statement),
                "{}: the log has no {statement}: {reads:?}",
                call.case,
            );
        }
        assert_no_other_leaf_of_the_runs(&client, run, call.case, &reads).await;
    }
}

/// The insert of a task run names no table of the runs, and the insert of a child run
/// names the runs once, as the table that it writes: none of them reads a row of a run.
#[tokio::test]
async fn the_inserts_of_a_step_call_read_no_row_of_a_run() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let log = CallLog::of(&capture);
    let in_body = log.clone();

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Info,
        &begun,
        &long_wake_up(&fx),
        move |ctx| Box::pin(async move { every_step_call(ctx, &in_body).await }),
    )
    .await
    .expect("the turn runs");

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Yield { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(capture.events_past_bound(), 0, "the capture holds them all");
    let calls = log.take_calls();
    for (case, insert, times) in INSERTS {
        let named: Vec<Option<usize>> = calls
            .iter()
            .filter(|call| call.case == case)
            .map(|call| call.names_of_the_runs_in(insert))
            .collect();
        assert_eq!(named, [Some(times)], "{case}: {insert}");
    }
}
