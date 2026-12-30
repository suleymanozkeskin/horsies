//! A turn that starts a list of queued steps in two groups, against what can come between
//! the two transactions: a pause, a cancel, or the turn of another run that starts a list
//! with the same limit keys in the opposite order.
//!
//! The setup begins the wake-ups of two runs. The task of the steps has a run limit with
//! one place for each key, and each group names both keys. Session `turn` runs the first
//! wake-up. Session `other` commands its run, or runs the second wake-up.
//!
//! Checks after each order: no statement failed (a wait cycle between the two turns fails
//! one), each group is in the record whole or not at all, and the counters of the run and
//! of the limit keys fit the rows.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use futures::future::BoxFuture;
use tokio_postgres::Client;

use super::super::super::support::durable;
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::pending_step_end::{command, failure_of, Outcome};
use super::walk_plan;
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableRunOptions, DurableTaskBatch,
    DurableTaskBatchItem, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget,
};
use perennial_core_model::core::keys::key_text::canonical_key_text;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const SESSIONS: &[&str] = &["turn", "other"];
const TURN_SESSION: SessionIndex = SessionIndex(0);
const OTHER_SESSION: SessionIndex = SessionIndex(1);

const FLOW: &str = "dur.starts_a_list";
const TASK: &str = "t.keyed";
const LIMIT: &str = "lim.one_for_each_key";
/// The limit keys of each group, in item order, as JSON texts.
const KEYS: [&str; 2] = ["\"a\"", "\"b\""];
const OPPOSITE_KEYS: [&str; 2] = ["\"b\"", "\"a\""];
/// The steps of a whole list: two groups of the two keys.
const LIST: i64 = 4;

/// The most orders of one walk. Engine tuning: a report says when a walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What session `other` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Other {
    Pause,
    Cancel,
    StartsTheOppositeList,
}

struct ListPair {
    first: BegunWakeUp,
    second: BegunWakeUp,
    other: Other,
}

/// One turn of `begun`, whose body starts two groups with the limit keys `keys`.
async fn turn(
    url: &str,
    begun: &BegunWakeUp,
    keys: [&'static str; 2],
) -> Result<DurableTurnOutcome, BrokerError> {
    let options = DurableRunOptions::for_test_url(url);
    let pool = Arc::new(core_pool_for_test_url(url));
    let report = run_durable_wake_up(pool, StatementLog::Off, begun, &options, move |ctx| {
        Box::pin(async move {
            let group = |items_after| DurableTaskBatch {
                task_name: TASK.to_owned(),
                items: keys.map(item_of).to_vec(),
                items_after,
                candidates: perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
            };
            let steps = ctx.start_tasks(group(2)).await?;
            let _later = ctx.start_tasks(group(0)).await?;
            let _ended = ctx.await_step(steps[0])?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await?;
    Ok(report.outcome)
}

fn item_of(key: &str) -> DurableTaskBatchItem {
    DurableTaskBatchItem {
        plain_input: b"1".to_vec().into(),
        priority_override: None,
        limit_key_json: Some(canonical_key_text(key.as_bytes()).expect("a key text")),
        end_hooks: Vec::new(),
        deadline: None,
    }
}

impl Pair for ListPair {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let (url, other) = (url.to_owned(), self.other);
        let (first, second) = (self.first.clone(), self.second.clone());
        match session {
            TURN_SESSION => Box::pin(async move { Outcome::Turn(turn(&url, &first, KEYS).await) }),
            OTHER_SESSION => Box::pin(async move {
                match other {
                    Other::Pause => command(&url, &first, WorkflowRunCommandAction::Pause).await,
                    Other::Cancel => {
                        let cancel = WorkflowRunCommandAction::Cancel {
                            running_steps: EndingTaskPolicy::IncludeRunning,
                        };
                        command(&url, &first, cancel).await
                    }
                    Other::StartsTheOppositeList => {
                        Outcome::Turn(turn(&url, &second, OPPOSITE_KEYS).await)
                    }
                }
            }),
            SessionIndex(unknown) => panic!("the pair has two sessions, not session {unknown}"),
        }
    }

    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        _releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failed: Vec<String> = ends.iter().filter_map(failure_of).collect();
            let runs: &[&BegunWakeUp] = match self.other {
                Other::Pause | Other::Cancel => &[&self.first],
                Other::StartsTheOppositeList => &[&self.first, &self.second],
            };
            for run in runs {
                failed.extend(record_failures(observer, run, self.other).await);
            }
            failed.extend(limit_failures(observer).await);
            failed
        })
    }
}

/// The rules of the record of `begun` that the order broke.
async fn record_failures(observer: &Client, begun: &BegunWakeUp, other: Other) -> Vec<String> {
    let row = observer
        .query_one(
            "SELECT count(s.step_seq) AS steps, \
                    coalesce(max(s.step_seq), 0)::int8 AS last_step, \
                    count(s.step_seq) FILTER (WHERE s.state = 3) AS open_rows, \
                    count(t.id) AS task_runs, \
                    r.open_steps::int8 AS open_steps \
             FROM perennial.perennial_workflow_runs r \
             LEFT JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id \
             LEFT JOIN perennial.perennial_task_runs t ON t.id = s.task_run_id \
             WHERE r.id = $1 GROUP BY r.open_steps",
            &[&begun.workflow_run_id],
        )
        .await
        .expect("read the record");
    let steps: i64 = row.get("steps");
    let (last_step, task_runs): (i64, i64) = (row.get("last_step"), row.get("task_runs"));
    let (open_rows, open_steps): (i64, i64) = (row.get("open_rows"), row.get("open_steps"));
    let whole_groups = match other {
        Other::Pause | Other::Cancel => steps % 2 == 0 && steps <= LIST,
        Other::StartsTheOppositeList => steps == LIST,
    };
    let rules = [
        (whole_groups, "each group is written whole or not at all"),
        (last_step == steps, "the step numbers have no gap"),
        (task_runs == steps, "each step has its task run"),
        (open_rows == open_steps, "the run counts its open steps"),
    ];
    rules
        .into_iter()
        .filter(|(holds, _)| !holds)
        .map(|(_, rule)| format!("broken: {rule} ({steps} steps, {task_runs} task runs)"))
        .collect()
}

/// The limit keys whose counts do not fit the queue entries.
async fn limit_failures(observer: &Client) -> Vec<String> {
    observer
        .query(
            "SELECT k.holders::int8, k.waiters::int8, e.places, e.waiting \
             FROM perennial.perennial_run_limit_keys k \
             CROSS JOIN LATERAL ( \
                 SELECT count(*) FILTER (WHERE q.state <> 6) AS places, \
                        count(*) FILTER (WHERE q.state = 6) AS waiting \
                 FROM perennial.perennial_attempt_queue q \
                 WHERE q.run_limit_id = k.run_limit_id AND q.limit_key_digest = k.key_digest) e \
             WHERE (k.holders, k.waiters) IS DISTINCT FROM (e.places, e.waiting) OR k.holders > 1",
            &[],
        )
        .await
        .expect("read the limit keys")
        .iter()
        .map(|row| {
            let counts: [i64; 4] = [row.get(0), row.get(1), row.get(2), row.get(3)];
            format!("broken: a key counts its places and waiters: {counts:?}")
        })
        .collect()
}

/// The template: two runs whose wake-ups began.
async fn set_up(other: Other) -> (ListPair, GraphTestHarness) {
    let flow = durable(FLOW).with_step_definitions(vec![WaitTarget::Task(TASK.to_owned())]);
    let limit = RunLimitDeclaration {
        name: LIMIT.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: Some("tenant".to_owned()),
        scope: RunLimitScope::InputField,
    };
    let binding = RunLimitBinding {
        limit_name: LIMIT.to_owned(),
        scope: RunLimitScope::InputField,
    };
    let config = HarnessConfig::default()
        .with_run_limit(limit)
        .with_task(TASK, Some(binding))
        .with_workflow(flow);
    let h = GraphTestHarness::new(config).await;
    let _first = h.start_graph(FLOW, 1, b"{}").await;
    let first = h.begin_next_wake_up_of(FLOW).await;
    let _second = h.start_graph(FLOW, 1, b"{}").await;
    let second = h.begin_next_wake_up_of(FLOW).await;
    let pair = ListPair {
        first,
        second,
        other,
    };
    (pair, h)
}

async fn every_order_keeps_the_record(name: &'static str, other: Other) {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let (pair, h) = set_up(other).await;
    let bounds = WalkBounds {
        preemptions: 1,
        freezes: FreezeMoves::Off,
    };
    let timeout = IdleTransactionTimeout::ServerValue;
    let (client, url) = (h.db.client(), h.db.url());
    let end = WalkEnd::AllOrders;
    let plan = walk_plan(client, url, bounds, timeout, ORDER_LIMIT, end).await;
    h.pool.close();
    let template = WalkTemplate::seal(h.db.name()).await;
    let report = walk_pair(name, &pair, &template, plan).await;
    println!("{}", report.text());
    h.teardown().await;
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}

#[tokio::test]
async fn a_pause_between_two_groups_of_a_list_leaves_whole_groups() {
    every_order_keeps_the_record("start of a list x pause", Other::Pause).await;
}

#[tokio::test]
async fn a_cancel_between_two_groups_of_a_list_leaves_whole_groups() {
    every_order_keeps_the_record("start of a list x cancel", Other::Cancel).await;
}

#[tokio::test]
async fn two_lists_with_opposite_limit_keys_never_wait_for_each_other_in_a_cycle() {
    let other = Other::StartsTheOppositeList;
    every_order_keeps_the_record("start of a list x opposite list", other).await;
}
