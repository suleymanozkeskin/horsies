//! The statements and the lock entries of the workflow write paths, and the
//! generic plan of each statement.
//!
//! One run of each form goes through its paths with `StatementLog::Info`: a
//! graph of 20 nodes (its start, the build by its first wake-up, the end of a
//! root step, the wake-up slice that starts the next layer) and a durable
//! function (its start, a turn that records two sends and waits for a signal,
//! the signal, the turn that ends the run). The task attempts of a step run
//! with no statement log: they are the task path. The lock census notes each
//! transaction at its commit.
//!
//! Each distinct statement is explained with `EXPLAIN (GENERIC_PLAN)` twice:
//! on a second database of the same registrations, whose leaves are empty and
//! never analyzed, and on the measured database after a population (a start
//! batch of graph runs, a durable run with its sends) and `ANALYZE`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_postgres::{Client, SimpleQueryMessage};
use uuid::Uuid;

use super::graph_build::layered_graph;
use super::support::{
    database_clock, install_lock_census, noted_transactions, print_census_by_phase, print_measure,
    Phase,
};
use perennial_core_durable::durable::graph_steps::execute_graph_wake_up;
use perennial_core_durable::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::{CapturedEvent, LogCapture};
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PrepareWorkflowStartConfig,
    WorkflowStartBatch, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, start_workflow_batch, StartMode, StartWorkflowItemOutcome,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The graph workflow of the census.
const GRAPH: &str = "wf.census";
/// The nodes of its graph.
const GRAPH_NODES: usize = 20;
/// The durable function of the census.
const DURABLE: &str = "dur.census";
/// The signal that the durable function waits for.
const GO: &str = "go";
/// The buffer of [`GO`].
const GO_BUFFER: i32 = 8;
/// The sends of the durable function's first turn.
const DURABLE_SENDS: usize = 2;
/// The graph runs of the population before `ANALYZE`.
const POPULATION_RUNS: usize = 1_000;
/// The sends of the durable run of the population.
const POPULATION_SENDS: usize = 1_000;
/// The step bound of a segment, above the population's sends.
const POPULATION_SEGMENT_STEPS: i32 = 10_000;
/// The lock modes that one transaction holds on one relation of the signal
/// send: `ACCESS SHARE` for a read and `ROW EXCLUSIVE` for a write.
const SIGNAL_SEND_MODES_PER_RELATION: i64 = 2;
/// The most relation lock entries of the signal send on the relations that
/// are not leaves of the run, step and signal tables: the lookup tables and
/// the partitioned parents that it reads, their indexes, and the tables that
/// it writes next to the signal (the wake-up queue, the inbox, the feed and
/// the notice outbox). The path locks 48 of them on PostgreSQL 18.2; the
/// number does not depend on the leaves of the database.
const SIGNAL_SEND_OTHER_RELATION_ENTRIES_MAXIMUM: i64 = 52;
/// The future leaf widths that the signal send test adds to the run tables,
/// so that a plan which locks every leaf takes many entries.
const SIGNAL_SEND_LEAD_LEAVES: u16 = 30;
/// The leaves that the run table must have in the signal send test.
const SIGNAL_SEND_LEAVES_MINIMUM: i64 = 20;
/// The statement log of the measured paths.
const LOG: StatementLog = StatementLog::Info;
/// The target of the statement events.
const STATEMENT_TARGET: &str = "perennial.sql";
/// The tables whose writes the census notes.
const NOTED_TABLES: [&str; 10] = [
    "perennial_workflow_runs",
    "perennial_workflow_run_steps",
    "perennial_workflow_run_inbox",
    "perennial_workflow_run_signals",
    "perennial_wake_up_queue",
    "perennial_attempt_queue",
    "perennial_task_runs",
    "perennial_task_run_ends",
    "perennial_feed_pending",
    "perennial_caller_commands",
];

fn census_config() -> HarnessConfig {
    HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH))
        .with_workflow(
            WorkflowSpecConfig {
                form: WorkflowForm::DurableFunction,
                ..WorkflowSpecConfig::graph(DURABLE)
            }
            .with_signal(GO, GO_BUFFER),
        )
        .observing_all_definitions()
}

async fn census_harness() -> GraphTestHarness {
    let mut h = GraphTestHarness::new(census_config()).await;
    h.register_builder(GRAPH, 1, |_| Ok(layered_graph(GRAPH_NODES)));
    h
}

async fn start(h: &GraphTestHarness, workflow: &str) -> Uuid {
    let item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start");
    match start_workflow(
        &h.pool,
        LOG,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("the start")
    .item
    {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other @ StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("expected a started run, got {other:?}")
        }
    }
}

/// Claims and begins the due wake-up of a run of `workflow`.
async fn begin(h: &GraphTestHarness, workflow: &str) -> BegunWakeUp {
    let versions: Vec<i32> = h
        .ids
        .workflow_versions
        .iter()
        .filter(|((name, _), _)| name == workflow)
        .map(|(_, id)| *id)
        .collect();
    let routes = h
        .all_wake_up_routes()
        .into_iter()
        .filter(|route| versions.contains(&route.workflow_version_id))
        .collect();
    let claim = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes,
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, LOG, &claim)
        .await
        .expect("the claim")
        .claimed
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no wake-up of {workflow} is due"));
    let request = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, LOG, &request)
        .await
        .expect("the begin")
    {
        BeginWakeUpOutcome::Begun(begun) => begun,
        other @ (BeginWakeUpOutcome::AlreadyBegun(_)
        | BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("expected a begun wake-up, got {other:?}"),
    }
}

async fn graph_wake_up(h: &GraphTestHarness) {
    let begun = begin(h, GRAPH).await;
    let _outcome = execute_graph_wake_up(
        &h.pool,
        LOG,
        None,
        &begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    )
    .await
    .expect("the graph wake-up");
}

async fn root_step_ends(h: &GraphTestHarness) {
    let running = h.claim_and_begin_one_task().await.expect("a root step");
    h.finish_running_attempt(&running, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
}

/// A body that records its sends, then waits for [`GO`].
fn sends_then_waits(
    item: TaskSendItem,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            for _ in 0..DURABLE_SENDS {
                let _sent = ctx.send(item.clone()).await?;
            }
            let go = WaitMember::Signal(SignalArrival::Declared {
                name: GO.to_owned(),
                match_key: SignalMatchKey::NoKey,
            });
            let hour =
                WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(3_600)));
            let _answer = ctx.wait_first(&[go], hour).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

async fn durable_turn(h: &GraphTestHarness) -> DurableTurnOutcome {
    let begun = begin(h, DURABLE).await;
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"\"sent\"".to_vec());
    run_durable_wake_up(
        Arc::clone(&h.pool),
        LOG,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        sends_then_waits(item),
    )
    .await
    .expect("a durable wake-up")
    .outcome
}

async fn signal_go(h: &GraphTestHarness, run: Uuid) {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            DURABLE.to_owned(),
        ),
        signal_name: GO.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a signal");
    let _answer = send_signal(&h.pool, LOG, None, None, &prepared)
        .await
        .expect("the signal is accepted");
}

/// A body that records `count` sends and completes.
fn sends_only(
    count: usize,
    item: TaskSendItem,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    move |ctx| {
        Box::pin(async move {
            for _ in 0..count {
                let _sent = ctx.send(item.clone()).await?;
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// Fills the measured database before `ANALYZE`: [`POPULATION_RUNS`] graph
/// runs of one start batch, and a durable run with [`POPULATION_SENDS`]
/// sends, with no statement log.
async fn populate(h: &GraphTestHarness) {
    let items = (0..POPULATION_RUNS)
        .map(|_| WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{}".to_vec()))
        .collect();
    let batch = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a start batch");
    let _started = start_workflow_batch(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        StartMode::Fresh,
    )
    .await
    .expect("the population's start batch");
    let _durable = h.start_graph(DURABLE, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(DURABLE).await;
    let options = DurableRunOptions {
        max_steps_per_segment: POPULATION_SEGMENT_STEPS,
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let item = TaskSendItem::new("t.echo", h.task_class_id, b"\"sent\"".to_vec());
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        sends_only(POPULATION_SENDS, item),
    )
    .await
    .expect("the population's durable wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "got {:?}",
        report.outcome
    );
}

/// A phase's label, its database start time and its first statement event.
struct Marked {
    phase: Phase,
    first_event: usize,
}

async fn mark(observer: &Client, capture: &LogCapture, marks: &mut Vec<Marked>, label: &str) {
    let began_at = database_clock(observer).await;
    marks.push(Marked {
        phase: Phase {
            label: label.to_owned(),
            began_at,
        },
        first_event: capture.events().len(),
    });
}

async fn run_paths(h: &GraphTestHarness, observer: &Client, capture: &LogCapture) -> Vec<Marked> {
    let mut marks = Vec::new();
    mark(observer, capture, &mut marks, "graph start").await;
    let _graph = start(h, GRAPH).await;
    mark(
        observer,
        capture,
        &mut marks,
        "graph first wake-up: the build",
    )
    .await;
    graph_wake_up(h).await;
    mark(
        observer,
        capture,
        &mut marks,
        "graph root step: claim, begin, end",
    )
    .await;
    root_step_ends(h).await;
    mark(observer, capture, &mut marks, "graph wake-up slice").await;
    graph_wake_up(h).await;
    mark(observer, capture, &mut marks, "durable start").await;
    let durable = start(h, DURABLE).await;
    mark(
        observer,
        capture,
        &mut marks,
        "durable turn: two sends, a wait",
    )
    .await;
    let first = durable_turn(h).await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "got {first:?}"
    );
    mark(observer, capture, &mut marks, "signal send").await;
    signal_go(h, durable).await;
    mark(
        observer,
        capture,
        &mut marks,
        "durable turn: replay and the end",
    )
    .await;
    let last = durable_turn(h).await;
    assert!(
        matches!(last, DurableTurnOutcome::Completed { .. }),
        "got {last:?}"
    );
    marks
}

/// The distinct statements of the events: (name, SQL) with the first phase
/// that ran it and its executions.
fn distinct_statements(
    events: &[CapturedEvent],
    marks: &[Marked],
) -> BTreeMap<(String, String), (String, u32)> {
    let mut statements: BTreeMap<(String, String), (String, u32)> = BTreeMap::new();
    for (index, event) in events.iter().enumerate() {
        if event.target != STATEMENT_TARGET {
            continue;
        }
        let phase = marks
            .iter()
            .rev()
            .find(|marked| marked.first_event <= index)
            .map_or_else(String::new, |marked| marked.phase.label.clone());
        let name = event.field("statement").unwrap_or_default().to_owned();
        let entry = statements
            .entry((name, event.message.clone()))
            .or_insert((phase, 0));
        entry.1 += 1;
    }
    statements
}

/// The generic plan of `sql` on `client`, or the error of the explain.
async fn generic_plan(client: &Client, sql: &str) -> Value {
    match client
        .simple_query(&format!("EXPLAIN (GENERIC_PLAN, COSTS OFF) {sql}"))
        .await
    {
        Ok(messages) => {
            let lines: Vec<String> = messages
                .iter()
                .filter_map(|message| {
                    if let SimpleQueryMessage::Row(row) = message {
                        row.get(0).map(str::to_owned)
                    } else {
                        None
                    }
                })
                .collect();
            json!({ "plan": lines })
        }
        Err(error) => json!({ "error": error.to_string() }),
    }
}

async fn print_statements_and_plans(
    statements: &BTreeMap<(String, String), (String, u32)>,
    empty: &Client,
    analyzed: &Client,
) {
    for ((name, sql), (phase, executions)) in statements {
        print_measure(&json!({
            "measure": "statement",
            "phase": phase,
            "name": name,
            "executions": executions,
            "sql": sql,
            "plan_on_empty_leaves": generic_plan(empty, sql).await,
            "plan_after_analyze": generic_plan(analyzed, sql).await,
        }));
    }
}

#[tokio::test]
#[ignore = "a measure: run alone with --ignored --nocapture"]
async fn the_workflow_paths_name_their_statements_and_lock_entries_and_each_statement_has_a_generic_plan(
) {
    let h = census_harness().await;
    let fresh = census_harness().await;
    let observer = h.db.connect().await;
    install_lock_census(&observer, &NOTED_TABLES).await;
    let capture = LogCapture::new();
    let marks = {
        let _capturing = capture.set_default();
        run_paths(&h, &observer, &capture).await
    };
    assert_eq!(
        capture.events_past_bound(),
        0,
        "every statement event is kept"
    );
    let phases: Vec<Phase> = marks.iter().map(|marked| marked.phase.clone()).collect();
    print_census_by_phase(
        "transaction_locks",
        &phases,
        &noted_transactions(&observer).await,
    );
    let statements = distinct_statements(&capture.events(), &marks);
    populate(&h).await;
    observer
        .batch_execute("ANALYZE")
        .await
        .expect("analyze the measured database");
    let empty = fresh.db.connect().await;
    print_statements_and_plans(&statements, &empty, &observer).await;
    fresh.teardown().await;
    h.teardown().await;
}

/// The one transaction of `noted` that wrote the signal rows.
fn signal_send_transaction(
    noted: &[super::support::NotedTransaction],
) -> &super::support::NotedTransaction {
    let sends: Vec<&super::support::NotedTransaction> = noted
        .iter()
        .filter(|tx| {
            tx.entries["written"].as_array().is_some_and(|written| {
                written.iter().any(|table| {
                    table
                        .as_str()
                        .is_some_and(|name| name.contains("perennial_workflow_run_signals_c"))
                })
            })
        })
        .collect();
    assert_eq!(
        sends.len(),
        1,
        "one transaction sends the signal: {sends:?}"
    );
    sends[0]
}

/// The relation lock entries that the transaction `xid` holds, in the fast
/// path and in the shared lock table together. A lock moves from the fast path
/// to the shared table when a strong lock on its relation is held anywhere on
/// the server, so only the sum does not depend on the other sessions.
async fn relation_entries_of(observer: &Client, xid: &str) -> i64 {
    observer
        .query_one(
            "SELECT coalesce(sum(entries), 0)::int8 FROM bench_lock_census \
             WHERE xid = $1::text::xid8 AND locktype = 'relation'",
            &[&xid],
        )
        .await
        .expect("read the relation lock entries of the transaction")
        .get(0)
}

/// The most relation lock entries that the send of a signal to `run` takes:
/// each leaf that holds rows of the run (its run row, its steps and its
/// signals) in each lock mode, with the indexes of the leaf, and the entries
/// of the relations that are not such leaves. The leaves come from the rows of
/// the run, not from the locks that the send took.
async fn signal_send_relation_entries_bound(observer: &Client, run: Uuid) -> i64 {
    let relations_of_leaves: i64 = observer
        .query_one(
            "WITH leaves AS ( \
                 SELECT tableoid AS leaf FROM perennial.perennial_workflow_runs WHERE id = $1 \
                 UNION SELECT tableoid FROM perennial.perennial_workflow_run_steps \
                     WHERE workflow_run_id = $1 \
                 UNION SELECT tableoid FROM perennial.perennial_workflow_run_signals \
                     WHERE workflow_run_id = $1) \
             SELECT coalesce(sum(1 + (SELECT count(*) FROM pg_index WHERE indrelid = leaf)), 0)::int8 \
             FROM leaves",
            &[&run],
        )
        .await
        .expect("count the relations of the leaves of the run")
        .get(0);
    SIGNAL_SEND_MODES_PER_RELATION * relations_of_leaves
        + SIGNAL_SEND_OTHER_RELATION_ENTRIES_MAXIMUM
}

#[tokio::test]
async fn a_signal_send_takes_the_lock_entries_of_its_own_leaves_on_a_database_with_many_leaves() {
    let h = census_harness().await;
    let coverage = CoverageOptions {
        lead_leaves: SIGNAL_SEND_LEAD_LEAVES,
        ..CoverageOptions::default()
    };
    ensure_partition_coverage(&h.pool, StatementLog::Off, &coverage)
        .await
        .expect("add the leaves ahead");
    let observer = h.db.connect().await;
    let leaves: i64 = observer
        .query_one(
            "SELECT count(*) FROM pg_partition_tree('perennial.perennial_workflow_runs'::regclass) WHERE isleaf",
            &[],
        )
        .await
        .expect("count the leaves of the run table")
        .get(0);
    assert!(
        leaves >= SIGNAL_SEND_LEAVES_MINIMUM,
        "the run table has {leaves} leaves"
    );
    install_lock_census(&observer, &NOTED_TABLES).await;
    let run = start(&h, DURABLE).await;
    let first = durable_turn(&h).await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "got {first:?}"
    );
    let before_send = database_clock(&observer).await;
    signal_go(&h, run).await;
    let sent: Vec<_> = noted_transactions(&observer)
        .await
        .into_iter()
        .filter(|tx| tx.noted_at >= before_send)
        .collect();
    let send = signal_send_transaction(&sent);
    let entries = relation_entries_of(&observer, &send.xid).await;
    let bound = signal_send_relation_entries_bound(&observer, run).await;
    assert!(
        entries <= bound,
        "the signal send takes {entries} entries of the relation locks, in the fast path and in the \
         shared lock table together, on {leaves} leaves; the bound of its own leaves is {bound}"
    );
    h.teardown().await;
}
