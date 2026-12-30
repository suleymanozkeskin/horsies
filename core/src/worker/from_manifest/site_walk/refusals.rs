//! The walk over the statements of a wake-up that the server refuses each time.
//!
//! A scenario runs once, and the walk takes every statement that the children
//! sent after their boot. Then the scenario runs again for each of these
//! statements, and the server refuses each run of it in the children, for a
//! cause that stays. A run that cannot go on costs nobody else anything, so
//! after each run these rules hold:
//! - the run completed, because it does not need the statement, or a run of its
//!   tree is quarantined, and its detail names the statement. A run whose every
//!   commit is refused stays open: its quarantine needs a commit too;
//! - a task that ran on the same shared child meanwhile completed, and so did a
//!   task that came after the stop of the run;
//! - no child process ended before the stop of the worker.
//!
//! A run that did not reach its statement again proves nothing: the walk prints
//! it as not reached.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::run::{run_once, Served, WorkStop};
use super::scenarios::{completed, run_completed, Flow, Scenario, CHILD_PROCESSES};
use super::sites::Order;
use super::{END_BOUND, RUNS_AT_ONCE};
use crate::worker::from_manifest::test_child::PAUSE_TASK;
use perennial_core_db::db::statement_sites::{SiteEffect, WatchWork};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::model_test_support::test_dir::TestDir;

/// The longest pause of the task beside a refused run: shorter than the time
/// limit of 30 s that a task on a shared seat has in the walk.
const LONGEST_PAUSE: Duration = Duration::from_secs(20);

/// The input of the task that runs beside the refused wake-ups: it pauses until
/// `file` exists, which the walk makes after the stop of the run. A run that
/// stops later than [`LONGEST_PAUSE`] has the task beside it for that time only.
fn pause_until(file: &str) -> Vec<u8> {
    json!({"micros": LONGEST_PAUSE.as_micros(), "until_file": file})
        .to_string()
        .into_bytes()
}

/// The statement that ends each transaction.
const COMMIT: &str = "commit";

/// What a run with a refused statement gave.
struct RefusedRun {
    /// How the work of the run stopped.
    stop: String,
    /// Whether the server refused the statement at least once.
    acted: bool,
    /// The rules that did not hold.
    broken: Vec<String>,
}

/// Runs `flow` once for each statement of its wake-ups, which the server
/// refuses each time. It prints one line for each run, and gives the runs that
/// broke a rule.
pub(super) async fn refuse_each_statement(
    scenario: &'static Scenario,
    flow: &'static Flow,
) -> Vec<String> {
    let statements = statements_of_the_wake_ups(scenario).await;
    let slots = Arc::new(Semaphore::new(RUNS_AT_ONCE));
    let mut running: JoinSet<(String, RefusedRun)> = JoinSet::new();
    for statement in statements {
        let slots = Arc::clone(&slots);
        let _task = running.spawn(async move {
            let _slot = slots
                .acquire_owned()
                .await
                .expect("the walk keeps its slots");
            let run = tokio::spawn(run_refusing(scenario, flow, statement.clone())).await;
            let report = run.unwrap_or_else(|ended| RefusedRun {
                stop: "no stop".to_owned(),
                acted: true,
                broken: vec![format!("the run panicked: {ended}")],
            });
            (statement, report)
        });
    }
    let mut broken = Vec::new();
    while let Some(ended) = running.join_next().await {
        let (statement, report) = ended.expect("a run reports its panic");
        let line = format!("{statement} refused each time: {}", report.stop);
        println!("site walk {}: {line}", scenario.name);
        if !report.acted {
            println!("site walk {}: NOT REACHED {statement}", scenario.name);
        }
        if !report.broken.is_empty() {
            let rules = report.broken.join("; ");
            println!("site walk {}: BROKEN {line}: {rules}", scenario.name);
            broken.push(format!("{line}: {rules}"));
        }
    }
    broken.sort();
    broken
}

/// The statements that the children of `scenario` sent after their boot. A
/// server that runs refuses no begin and no rollback, so these are not there.
async fn statements_of_the_wake_ups(scenario: &'static Scenario) -> BTreeSet<String> {
    let baseline = run_once(scenario, Order::NoAct).await;
    assert!(
        baseline.failures.is_empty(),
        "{}: the run with no refusal keeps the rules: {:?}",
        scenario.name,
        baseline.failures
    );
    let statements: BTreeSet<String> = baseline
        .child_sites
        .into_iter()
        .skip(baseline.boot_sites.len())
        .filter(|seen| seen.effect != SiteEffect::Bracket)
        .map(|seen| seen.name.statement)
        .collect();
    assert!(
        !statements.is_empty(),
        "{}: the wake-ups send statements",
        scenario.name
    );
    statements
}

/// Runs `flow` on a worker of its own while the server refuses each run of
/// `statement` in the children.
async fn run_refusing(
    scenario: &'static Scenario,
    flow: &'static Flow,
    statement: String,
) -> RefusedRun {
    let refuse = WatchWork::RefuseEach {
        statement: statement.clone(),
    };
    let served = Served::start(scenario, WatchWork::Record, refuse).await;
    let bench = &served.bench;
    let files = TestDir::new();
    let run_stopped = files.file("run_stopped");
    let beside = bench.send(PAUSE_TASK, &pause_until(&run_stopped)).await;
    timeout(END_BOUND, bench.begun(beside))
        .await
        .expect("the task beside the run begins within the bound of the walk");
    let run = bench.start_flow(flow).await;
    let mut broken = Vec::new();
    let stop = match timeout(END_BOUND, bench.work_stop(run)).await {
        Ok(stop) => {
            broken.extend(rule_of_the_stop(&statement, &stop).err());
            format!("{stop:?}")
        }
        Err(_elapsed) => {
            if statement != COMMIT {
                broken.push(format!("the run did not stop within {END_BOUND:?}"));
            }
            "no stop".to_owned()
        }
    };
    std::fs::write(&run_stopped, b"").expect("end the pause of the task beside the run");
    let after = bench.send(PAUSE_TASK, b"{}").await;
    for (what, task) in [
        ("the task beside the run", beside),
        ("the task after the run", after),
    ] {
        let rule = match timeout(END_BOUND, bench.task_end(task)).await {
            Ok(end) => completed(what, &end),
            Err(_elapsed) => Err(format!("{what} did not end within {END_BOUND:?}")),
        };
        broken.extend(rule.err());
    }
    let acted = served.acted();
    match served.stop().await {
        Ok(CHILD_PROCESSES) => {}
        Ok(children) => broken.push(format!(
            "the worker had {children} child processes for {CHILD_PROCESSES} places"
        )),
        Err(rule) => broken.push(rule),
    }
    RefusedRun {
        stop,
        acted,
        broken,
    }
}

/// Whether the work may stop as `stop` when the server refuses each run of
/// `statement`.
fn rule_of_the_stop(statement: &str, stop: &WorkStop) -> Result<(), String> {
    let (reason, detail) = match stop {
        WorkStop::Ended(state) => return run_completed("the run", *state),
        WorkStop::Quarantined { reason, detail } => (*reason, detail),
    };
    let names_the_statement = detail["statement"].as_str() == Some(statement);
    match reason == QuarantineReason::DatabaseStatementRefused.to_db_code() && names_the_statement {
        true => Ok(()),
        false => Err(format!("the quarantine {reason} says {detail}")),
    }
}
