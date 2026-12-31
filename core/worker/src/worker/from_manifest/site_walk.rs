//! A walk over the statement sites of a worker run, on PostgreSQL with real
//! child processes.
//!
//! A scenario is one piece of work of a worker: tasks, a durable function, a
//! graph, a cancel. The walk runs it once and records each statement that the
//! worker and its children send ([`perennial_core_db::db::statement_sites`]). Then it runs
//! the scenario again for each site and each act: it holds the task that got
//! the reply of a commit while every other task goes on, it loses the
//! connection before the statement, it loses the reply of a statement that the
//! server ran, or the server refuses the statement once. No order is written by
//! hand: a new statement of the worker is a new site.
//!
//! After each run these rules hold, whatever the act was:
//! - the work ends as the scenario says, within [`END_BOUND`];
//! - the tables of open work are empty and every permit is back;
//! - the worker serves until its stop, which leaves no child and no
//!   connection.
//!
//! The walk of a scenario prints one line for each run that broke a rule or
//! that took [`SLOW_BY`] longer than the run with no act: work that waited for
//! a safety poll instead of its notice.
//!
//! A second walk refuses each statement of a wake-up every time ([`refusals`]).
//!
//! To add a scenario: write its definitions and its drive as a [`Scenario`],
//! and a test that walks it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod refusals;
mod run;
mod scenarios;
mod sites;
mod warm_up;

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use self::run::{run_once, RunReport};
use self::scenarios::Scenario;
use self::sites::{orders_of, Order};

/// The longest that the work of a run takes to its end. A claim whose reply
/// was lost costs its lease ([`run`], 20 s), then the time to the next recovery
/// pass (one each lease), then a safety poll (5 s): 45 s, and the work itself.
/// A stranded claim waits for ever, so it passes this bound.
const END_BOUND: Duration = Duration::from_secs(60);
/// A run that takes this much longer than the run with no act is reported:
/// longer than a hold, shorter than the safety poll of a lost notice.
const SLOW_BY: Duration = Duration::from_secs(3);
/// The length of a hold. Engine tuning: long against the statements of the
/// other tasks (milliseconds), short against each bound of the worker.
const HOLD: Duration = Duration::from_millis(700);
/// The runs of one walk at a time. Engine tuning: each has a worker with
/// children of its own; more runs load the host, fewer take longer.
const RUNS_AT_ONCE: usize = 6;
/// The workers that all walks of the test process run at a time.
///
/// The walks share the open files of their process with each other and with the
/// tests beside them, commonly 1,024. Eight walks with [`RUNS_AT_ONCE`] each
/// passed that limit. Engine tuning: the runs of four walks. Fewer take longer,
/// more use up the files.
const WORKERS_AT_ONCE: usize = 4 * RUNS_AT_ONCE;
/// The places of the workers of all walks.
static WORKER_PLACES: Semaphore = Semaphore::const_new(WORKERS_AT_ONCE);

/// What a walk found.
#[derive(Debug)]
struct WalkReport {
    baseline: Duration,
    runs: usize,
    /// The runs whose act was not reached: the site did not come back.
    not_reached: Vec<String>,
    /// The runs that broke a rule, with their failures.
    broken: Vec<String>,
    /// The runs that kept the rules and took [`SLOW_BY`] longer.
    slow: Vec<String>,
}

/// Walks every site of `scenario` with every act.
async fn walk(scenario: &'static Scenario) -> WalkReport {
    let baseline = run_once(scenario, Order::NoAct).await;
    assert!(
        baseline.failures.is_empty(),
        "{}: the run with no act keeps the rules: {:?}",
        scenario.name,
        baseline.failures
    );
    let orders = orders_of(&baseline);
    let slots = Arc::new(Semaphore::new(RUNS_AT_ONCE));
    let mut running: JoinSet<(Order, RunReport)> = JoinSet::new();
    for order in orders {
        let slots = Arc::clone(&slots);
        let _task = running.spawn(async move {
            let _slot = slots
                .acquire_owned()
                .await
                .expect("the walk keeps its slots");
            let report = run_once(scenario, order.clone()).await;
            (order, report)
        });
    }
    let mut found = WalkReport {
        baseline: baseline.elapsed,
        runs: 0,
        not_reached: Vec::new(),
        broken: Vec::new(),
        slow: Vec::new(),
    };
    while let Some(ended) = running.join_next().await {
        let (order, report) = ended.expect("a run reports its panic");
        found.add(&order, &report);
    }
    found.broken.sort();
    found.slow.sort();
    found.not_reached.sort();
    found.print(scenario.name);
    found
}

impl WalkReport {
    fn add(&mut self, order: &Order, report: &RunReport) {
        self.runs += 1;
        let elapsed = report.elapsed.as_secs_f64();
        if !report.failures.is_empty() {
            let failures = report.failures.join("; ");
            self.broken
                .push(format!("{order} [{elapsed:.1} s]: {failures}"));
        } else if !report.acted {
            self.not_reached.push(order.to_string());
        } else if report.elapsed > self.baseline + SLOW_BY {
            self.slow.push(format!("{order} [{elapsed:.1} s]"));
        }
    }

    fn print(&self, scenario: &str) {
        println!(
            "site walk {scenario}: {} runs, baseline {:.1} s, {} broken, {} slow, {} not reached",
            self.runs,
            self.baseline.as_secs_f64(),
            self.broken.len(),
            self.slow.len(),
            self.not_reached.len()
        );
        for (what, lines) in [
            ("BROKEN", &self.broken),
            ("SLOW", &self.slow),
            ("NOT REACHED", &self.not_reached),
        ] {
            for line in lines {
                println!("site walk {scenario}: {what} {line}");
            }
        }
    }
}

macro_rules! walks {
    ($($(#[$doc:meta])* $test:ident => $scenario:expr;)*) => {
        $(
            $(#[$doc])*
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $test() {
                let report = walk(&$scenario).await;
                assert!(report.broken.is_empty(), "{:#?}", report.broken);
            }
        )*
    };
}

walks! {
    /// Five echo tasks at once on an isolated and a shared child, under a
    /// cluster cap of two permits.
    a_burst_of_tasks_ends_whatever_happens_at_one_statement => scenarios::TASK_BURST;
    /// A durable function with a task step, a sleep and a recorded value.
    a_durable_function_ends_whatever_happens_at_one_statement => scenarios::DURABLE;
    /// A durable function that makes one call of each kind.
    a_function_with_every_call_ends_whatever_happens_at_one_statement => scenarios::EVERY_CALL;
    /// A graph of two tasks, a join and a child durable function.
    a_graph_ends_whatever_happens_at_one_statement => scenarios::GRAPH;
    /// The cancel of a task whose body runs.
    a_cancelled_task_ends_whatever_happens_at_one_statement => scenarios::CANCELLED_TASK;
}

macro_rules! walks_of_refusals {
    ($($(#[$doc:meta])* $test:ident => $scenario:expr, $flow:expr;)*) => {
        $(
            $(#[$doc])*
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $test() {
                let broken = refusals::refuse_each_statement(&$scenario, &$flow).await;
                assert!(broken.is_empty(), "{broken:#?}");
            }
        )*
    };
}

walks_of_refusals! {
    /// A durable function with a task step, a sleep and a recorded value.
    a_refused_statement_stops_the_durable_function_that_needs_it_and_nobody_else
        => scenarios::DURABLE, scenarios::DURABLE_RUN;
    /// A durable function that makes one call of each kind.
    a_refused_statement_stops_the_function_with_every_call_and_nobody_else
        => scenarios::EVERY_CALL, scenarios::EVERY_CALL_RUN;
    /// A graph of two tasks, a join and a child durable function.
    a_refused_statement_stops_the_graph_that_needs_it_and_nobody_else
        => scenarios::GRAPH, scenarios::GRAPH_RUN;
}
