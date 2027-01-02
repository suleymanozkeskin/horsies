//! The start of the root steps of a graph slice:
//! - the statements of a start do not grow with the roots;
//! - a start owes one notice on each distinct route;
//! - the rows of a start of many roots at once equal the rows of the same
//!   roots started one at a time.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use tokio_postgres::Client;
use uuid::Uuid;

use super::execute_graph_wake_up;
use super::root_dispatch::{
    ROOT_ATTEMPT_QUEUE_INSERT, ROOT_CHILD_RUNS_INSERT, ROOT_LIMIT_ARRIVE_BATCH,
    ROOT_ROUTE_PRIORITIES_UPSERT, ROOT_TASK_RUNS_INSERT, ROOT_WAKE_UP_QUEUE_INSERT,
};
use super::step_flush::BUILT_STEPS_INSERT;
use crate::durable_test_support::graph_harness::{
    plain_stored, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::defaults::FEED_GROUP_EVENTS_MAXIMUM;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::test_support::{CapturedEvent, LogCapture};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeKind, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::started_entries::ROOT_ROUTE_NOTICES_OWE;

/// The roots of one start: task roots, then child roots.
#[derive(Debug, Clone, Copy)]
struct RootCounts {
    tasks: i32,
    children: i32,
}

/// A graph that the harness builds with `counts` roots.
const FEW_ROOTS: &str = "wf.roots_few";
const MANY_ROOTS: &str = "wf.roots_many";
const ONE_BY_ONE: &str = "wf.roots_one_by_one";
const AT_ONCE: &str = "wf.roots_at_once";
const PAST_A_GROUP: &str = "wf.roots_past_a_group";
const LARGE_INPUTS: &str = "wf.roots_large_inputs";

const FEW: RootCounts = RootCounts {
    tasks: 2,
    children: 2,
};
const MANY: RootCounts = RootCounts {
    tasks: 40,
    children: 20,
};
const EQUALITY: RootCounts = RootCounts {
    tasks: 6,
    children: 4,
};
/// More task roots than one feed group holds.
const PAST_A_GROUP_TASKS: i32 = FEED_GROUP_EVENTS_MAXIMUM as i32 + 1;
/// The priority of the task roots, alternating, and of the child roots.
const TASK_PRIORITIES: [i16; 2] = [10, 20];
const CHILD_PRIORITY: i16 = 30;
/// The two child workflows: each has its own wake-up route.
const CHILD_WORKFLOWS: [&str; 2] = ["wf.child", "wf.grandchild"];
const STATEMENT_NAMES: [&str; 6] = [
    ROOT_ROUTE_PRIORITIES_UPSERT,
    ROOT_TASK_RUNS_INSERT,
    ROOT_ATTEMPT_QUEUE_INSERT,
    ROOT_CHILD_RUNS_INSERT,
    ROOT_WAKE_UP_QUEUE_INSERT,
    ROOT_ROUTE_NOTICES_OWE,
];

fn static_input(root: i32) -> Vec<u8> {
    plain_stored(format!("{{\"root\":{root}}}").as_bytes())
}

/// `counts.tasks` task roots (steps from 1), then `counts.children` child
/// roots; the run ends when each root ended.
fn blueprint(counts: RootCounts) -> GraphBlueprint {
    let mut nodes = Vec::new();
    let mut end = Vec::new();
    for idx in 0..counts.tasks {
        let step = idx + 1;
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.static_input = Some(static_input(step));
        spec.priority_override = Some(TASK_PRIORITIES[usize::from(idx % 2 == 1)]);
        nodes.push(GraphNodeSpec::task(
            step,
            format!("task{step}"),
            spec,
            vec![],
        ));
        end.push(GraphEdge::ended(step));
    }
    for child in 0..counts.children {
        let step = counts.tasks + child + 1;
        let which = usize::from(child % 2 == 1);
        let mut spec = GraphChildNodeSpec::new(CHILD_WORKFLOWS[which]);
        spec.priority_override = Some(CHILD_PRIORITY);
        spec.static_input = Some(static_input(step));
        nodes.push(GraphNodeSpec::child(
            step,
            format!("child{step}"),
            spec,
            vec![],
        ));
        end.push(GraphEdge::ended(step));
    }
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, end),
    }
}

async fn harness() -> GraphTestHarness {
    let mut cfg = HarnessConfig::default();
    for name in [
        FEW_ROOTS,
        MANY_ROOTS,
        ONE_BY_ONE,
        AT_ONCE,
        PAST_A_GROUP,
        LARGE_INPUTS,
    ] {
        cfg = cfg.with_workflow(WorkflowSpecConfig::graph(name));
    }
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(FEW_ROOTS, 1, |_| Ok(blueprint(FEW)));
    h.register_builder(MANY_ROOTS, 1, |_| Ok(blueprint(MANY)));
    h.register_builder(ONE_BY_ONE, 1, |_| Ok(blueprint(EQUALITY)));
    h.register_builder(AT_ONCE, 1, |_| Ok(blueprint(EQUALITY)));
    h.register_builder(PAST_A_GROUP, 1, |_| {
        Ok(blueprint(RootCounts {
            tasks: PAST_A_GROUP_TASKS,
            children: 0,
        }))
    });
    h
}

/// Runs the next wake-up of `workflow` with the statement log on; answers its
/// statement events.
async fn logged_wake_up(h: &GraphTestHarness, workflow: &str) -> Vec<CapturedEvent> {
    let begun = h.begin_next_wake_up_of(workflow).await;
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        let _outcome = execute_graph_wake_up(
            &h.pool,
            StatementLog::Info,
            None,
            &begun,
            &h.builders,
            h.wake_up_options.clone(),
            None,
        )
        .await
        .expect("the graph wake-up");
    }
    capture.events()
}

fn runs_of(events: &[CapturedEvent], statement: &str) -> usize {
    events
        .iter()
        .filter(|event| event.field("statement") == Some(statement))
        .count()
}

async fn texts(observer: &Client, sql: &str, run: Uuid) -> Vec<String> {
    observer
        .query(sql, &[&run])
        .await
        .expect("read the rows")
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect()
}

#[tokio::test]
async fn a_graph_start_runs_the_same_statements_for_four_roots_and_for_sixty() {
    let h = harness().await;
    h.start_graph(FEW_ROOTS, 1, b"{}").await;
    let few = logged_wake_up(&h, FEW_ROOTS).await;
    h.start_graph(MANY_ROOTS, 1, b"{}").await;
    let many = logged_wake_up(&h, MANY_ROOTS).await;
    assert_eq!(
        many.len(),
        few.len(),
        "a build that starts 60 roots runs the statements of a build that starts 4"
    );
    for name in STATEMENT_NAMES {
        assert_eq!(runs_of(&few, name), 1, "{name} once for 4 roots");
        assert_eq!(runs_of(&many, name), 1, "{name} once for 60 roots");
    }
    h.teardown().await;
}

/// The roots of a graph slice carry the trace of the run: each task run and
/// each child run takes the run's trace (`run_trace_id`) and a carrier whose
/// parent span is the span of its step, so the trace tree holds the run, its
/// steps and their runs.
#[tokio::test]
async fn a_graph_start_gives_every_task_and_child_root_the_trace_of_its_run() {
    let h = harness().await;
    let run = h.start_graph(FEW_ROOTS, 1, b"{}").await;
    let run_trace = Uuid::from_u128(0x4bf9_2f35_77b3_4da6_a3ce_929d_0e0e_4736);
    let observer = h.db.connect().await;
    observer
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET run_trace_id = $2 WHERE id = $1",
            &[&run, &run_trace],
        )
        .await
        .expect("set the trace of the run");
    let _events = logged_wake_up(&h, FEW_ROOTS).await;
    let tasks = observer
        .query(
            "SELECT t.trace_id, t.trace_carrier, \
                    perennial.perennial_span_carrier($2, perennial.perennial_step_span_id($1, t.step_seq)) \
             FROM perennial.perennial_task_runs t WHERE t.workflow_run_id = $1",
            &[&run, &run_trace],
        )
        .await
        .expect("read the task roots");
    assert!(!tasks.is_empty(), "the graph started no task root");
    for row in &tasks {
        assert_eq!(row.get::<_, Option<Uuid>>(0), Some(run_trace));
        let step_carrier: Option<String> = row.get(2);
        assert!(step_carrier.is_some(), "the carrier of the step span");
        assert_eq!(
            row.get::<_, Option<String>>(1),
            step_carrier,
            "a task root carries the run's trace under the span of its step"
        );
    }
    let children = observer
        .query(
            "SELECT c.trace_id, c.run_trace_id, c.trace_carrier, \
                    perennial.perennial_span_carrier($2, perennial.perennial_step_span_id($1, c.parent_step_seq)) \
             FROM perennial.perennial_workflow_runs c WHERE c.parent_workflow_run_id = $1",
            &[&run, &run_trace],
        )
        .await
        .expect("read the child roots");
    assert!(!children.is_empty(), "the graph started no child root");
    for row in &children {
        assert_eq!(row.get::<_, Option<Uuid>>(0), Some(run_trace));
        assert_eq!(row.get::<_, Option<Uuid>>(1), Some(run_trace));
        let step_carrier: Option<String> = row.get(3);
        assert!(step_carrier.is_some(), "the carrier of the step span");
        assert_eq!(
            row.get::<_, Option<String>>(2),
            step_carrier,
            "a child root carries the run's trace under the span of its step"
        );
    }
    h.teardown().await;
}

/// The inserts of the roots read no row of a run: the trace of the run comes
/// from the wake-up. The insert of the task runs names no table of the runs, and
/// the insert of the child runs names the runs once, as the table that it
/// writes.
#[tokio::test]
async fn a_graph_start_reads_no_row_of_a_run_for_the_trace_of_its_roots() {
    let h = harness().await;
    h.start_graph(FEW_ROOTS, 1, b"{}").await;
    let events = logged_wake_up(&h, FEW_ROOTS).await;
    for (statement, times) in [(ROOT_TASK_RUNS_INSERT, 0), (ROOT_CHILD_RUNS_INSERT, 1)] {
        let named: Vec<usize> = events
            .iter()
            .filter(|event| event.field("statement") == Some(statement))
            .map(|event| event.message.matches("perennial_workflow_runs").count())
            .collect();
        assert_eq!(named, [times], "{statement} names the runs");
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_start_runs_a_second_group_statement_for_the_roots_past_one_feed_group() {
    let mut h = harness().await;
    h.wake_up_options.max_starts_per_slice = usize::try_from(PAST_A_GROUP_TASKS).expect("a count");
    let run = h.start_graph(PAST_A_GROUP, 1, b"{}").await;
    let events = logged_wake_up(&h, PAST_A_GROUP).await;
    assert_eq!(runs_of(&events, ROOT_TASK_RUNS_INSERT), 2);
    assert_eq!(runs_of(&events, ROOT_ATTEMPT_QUEUE_INSERT), 2);
    assert_eq!(runs_of(&events, ROOT_ROUTE_PRIORITIES_UPSERT), 1);
    assert_eq!(runs_of(&events, ROOT_ROUTE_NOTICES_OWE), 1);
    let observer = h.db.connect().await;
    let groups = feed_groups_of(&observer, run).await;
    assert_eq!(
        groups,
        vec![FEED_GROUP_EVENTS_MAXIMUM, 1],
        "the events of the roots fill a group, then the next"
    );
    h.teardown().await;
}

/// The bytes of one input of [`LARGE_INPUTS`]: one statement holds two of them.
const LARGE_INPUT_BYTES: usize = 3 << 20;

/// Five task roots and five child roots, each with an input of [`LARGE_INPUT_BYTES`].
fn roots_with_large_inputs() -> GraphBlueprint {
    let mut graph = blueprint(RootCounts {
        tasks: 5,
        children: 5,
    });
    let input = plain_stored(format!("\"{}\"", "x".repeat(LARGE_INPUT_BYTES)).as_bytes());
    for node in &mut graph.nodes {
        match &mut node.kind {
            GraphNodeKind::Task(task) => task.static_input = Some(input.clone()),
            GraphNodeKind::ChildWorkflow(child) => child.static_input = Some(input.clone()),
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {}
        }
    }
    graph
}

/// The message of one statement holds 1 GiB at most, and the inputs of the nodes that one
/// build writes can be more than that together. The third input takes the finished inputs of
/// a slice above 8 MiB, so the slices start three roots, three, three and one.
#[tokio::test]
async fn the_inputs_of_the_built_and_started_roots_go_out_in_statements_of_bounded_bytes() {
    let mut h = harness().await;
    h.register_builder(LARGE_INPUTS, 1, |_| Ok(roots_with_large_inputs()));
    let _run = h.start_graph(LARGE_INPUTS, 1, b"{}").await;
    let mut statements = Vec::new();
    for _ in 0..4 {
        let events = logged_wake_up(&h, LARGE_INPUTS).await;
        statements.push((
            runs_of(&events, BUILT_STEPS_INSERT),
            runs_of(&events, ROOT_TASK_RUNS_INSERT),
            runs_of(&events, ROOT_CHILD_RUNS_INSERT),
        ));
    }
    assert_eq!(statements, [(5, 2, 0), (0, 1, 1), (0, 0, 2), (0, 0, 1)]);
    h.teardown().await;
}

/// The count of events of each feed group that names `run` as the other run
/// of a task or child start, in the order of the groups.
async fn feed_groups_of(observer: &Client, run: Uuid) -> Vec<usize> {
    observer
        .query(
            "SELECT event_count, events FROM perennial.perennial_feed_pending ORDER BY xact_id, seq",
            &[],
        )
        .await
        .expect("read the feed groups")
        .iter()
        .filter_map(|row| {
            let events: Vec<u8> = row.get(1);
            let decoded = decode_events(&events);
            let ours = decoded.iter().filter(|event| event.other == run).count();
            (ours > 0).then_some(decoded.len())
        })
        .collect()
}

/// The head of one packed feed event: what the tests compare.
#[derive(Debug, PartialEq, Eq)]
struct FeedEvent {
    kind: i16,
    subject: Uuid,
    other: Uuid,
    code: i16,
    detail: i16,
    number: i64,
}

/// The bytes of an event up to its data length.
const FEED_EVENT_HEAD_BYTES: usize = 54;
/// The width of a length field of an event.
const FEED_LENGTH_BYTES: usize = 2;

fn length_at(packed: &[u8], at: usize) -> usize {
    let length = u16::from_be_bytes([packed[at], packed[at + 1]]);
    usize::from(length)
}

/// Decodes a feed group: each event is its head, a data length and data, a
/// reason length and reason.
fn decode_events(packed: &[u8]) -> Vec<FeedEvent> {
    let mut events = Vec::new();
    let mut at = 0;
    while at < packed.len() {
        let event = &packed[at..];
        events.push(FeedEvent {
            kind: i16::from_be_bytes([event[0], event[1]]),
            subject: Uuid::from_slice(&event[2..18]).expect("a subject"),
            other: Uuid::from_slice(&event[18..34]).expect("an other"),
            code: i16::from_be_bytes([event[34], event[35]]),
            detail: i16::from_be_bytes([event[36], event[37]]),
            number: i64::from_be_bytes(event[38..46].try_into().expect("a number")),
        });
        let data = length_at(event, FEED_EVENT_HEAD_BYTES);
        let reason_at = FEED_EVENT_HEAD_BYTES + FEED_LENGTH_BYTES + data;
        let reason = length_at(event, reason_at);
        at += reason_at + FEED_LENGTH_BYTES + reason;
    }
    events
}

#[tokio::test]
async fn a_graph_start_owes_one_notice_on_each_distinct_route_of_its_roots() {
    let h = harness().await;
    let run = h.start_graph(MANY_ROOTS, 1, b"{}").await;
    let _events = logged_wake_up(&h, MANY_ROOTS).await;
    let observer = h.db.connect().await;
    let task_routes = routes_of(
        &observer,
        "SELECT DISTINCT route_id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
        run,
    )
    .await;
    let child_routes = routes_of(
        &observer,
        "SELECT DISTINCT q.route_id FROM perennial.perennial_workflow_runs r \
         JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
         WHERE r.parent_workflow_run_id = $1",
        run,
    )
    .await;
    assert_eq!(task_routes.len(), 1, "the task roots share one route");
    assert_eq!(
        child_routes.len(),
        2,
        "each child workflow has its own route"
    );
    let owed: Vec<(String, String)> = observer
        .query(
            "SELECT channel, payload FROM perennial.perennial_notice_outbox ORDER BY id",
            &[],
        )
        .await
        .expect("read the owed notices")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    for route in task_routes.iter().chain(&child_routes) {
        let channel = format!("perennial_route_{route}");
        let on_route = owed
            .iter()
            .filter(|(owed_on, _)| *owed_on == channel)
            .count();
        assert_eq!(on_route, 1, "one notice on {channel} for 60 roots");
    }
    h.teardown().await;
}

async fn routes_of(observer: &Client, sql: &str, run: Uuid) -> BTreeSet<i32> {
    observer
        .query(sql, &[&run])
        .await
        .expect("read the routes")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn a_graph_start_writes_each_distinct_route_priority_pair_once() {
    let h = harness().await;
    let run = h.start_graph(MANY_ROOTS, 1, b"{}").await;
    let _events = logged_wake_up(&h, MANY_ROOTS).await;
    let observer = h.db.connect().await;
    let pairs: Vec<(i32, i16)> = observer
        .query(
            "SELECT route_id, priority FROM perennial.perennial_route_priorities \
             WHERE priority = ANY($1::int2[]) ORDER BY route_id, priority",
            &[&vec![
                TASK_PRIORITIES[0],
                TASK_PRIORITIES[1],
                CHILD_PRIORITY,
            ]],
        )
        .await
        .expect("read the pairs")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let task_route = routes_of(
        &observer,
        "SELECT DISTINCT route_id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
        run,
    )
    .await;
    let child_routes = routes_of(
        &observer,
        "SELECT DISTINCT q.route_id FROM perennial.perennial_workflow_runs r \
         JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
         WHERE r.parent_workflow_run_id = $1",
        run,
    )
    .await;
    let mut expected: BTreeSet<(i32, i16)> = BTreeSet::new();
    for route in &task_route {
        expected.extend(TASK_PRIORITIES.iter().map(|priority| (*route, *priority)));
    }
    for route in &child_routes {
        expected.insert((*route, CHILD_PRIORITY));
    }
    assert_eq!(pairs, expected.into_iter().collect::<Vec<_>>());
    h.teardown().await;
}

/// Everything that a start of roots writes for `run`, without the ids and
/// times that differ between two runs: the task runs with their entries, the
/// child runs with their entries, the step rows, and the feed events with
/// their subjects named by step.
#[derive(Debug, PartialEq)]
struct StartedRows {
    task_runs: Vec<String>,
    child_runs: Vec<String>,
    steps: Vec<String>,
    feed_events: Vec<(i16, i32, i16, i16, i64)>,
    feed_groups: Vec<usize>,
}

const TASK_ROWS: &str = "SELECT to_jsonb(x)::text FROM ( \
     SELECT t.step_seq, t.limit_key_digest, t.task_name_id, t.route_id, t.options_id, \
            t.run_limit_id, t.priority, t.max_attempts, t.retention_class_id, t.origin, \
            t.invocation, encode(t.input, 'hex') AS input, t.deadline IS NULL AS no_deadline, \
            a.state, a.attempt, a.claims, a.origin AS entry_origin, a.route_id AS entry_route, \
            a.priority AS entry_priority, a.parked_at IS NULL AS entry_unparked, \
            a.limit_wait_seq, a.due_at = t.due_at AS entry_due_with_run \
     FROM perennial.perennial_task_runs t \
     JOIN perennial.perennial_attempt_queue a ON a.task_run_id = t.id \
     WHERE t.workflow_run_id = $1 ORDER BY t.step_seq) x";

const CHILD_ROWS: &str = "SELECT to_jsonb(x)::text FROM ( \
     SELECT r.parent_step_seq, r.request_digest, r.limit_key_digest, r.workflow_version_id, \
            r.run_limit_id, r.form, r.depth, r.build_stage, r.segment, r.segment_first_seq, \
            r.state, r.origin, r.open_steps, r.failed_steps, r.next_ended_rank, \
            r.wake_up_state, r.wake_up_placement, encode(r.input, 'hex') AS input, \
            r.deadline IS NULL AS no_deadline, q.route_id, q.priority, q.state AS entry_state, \
            q.run_limit_id AS entry_limit, q.deadline IS NULL AS entry_no_deadline, \
            q.parked_at IS NULL AS entry_unparked, q.limit_wait_seq \
     FROM perennial.perennial_workflow_runs r \
     JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = r.id \
     WHERE r.parent_workflow_run_id = $1 ORDER BY r.parent_step_seq) x";

const STEP_ROWS: &str = "SELECT to_jsonb(x)::text FROM ( \
     SELECT step_seq, kind, state, remaining_dependencies, succeeded_dependencies, \
            failed_dependencies, input_rank_bound, task_run_id IS NOT NULL AS has_task_run, \
            child_workflow_run_id IS NOT NULL AS has_child_run, ended_rank, \
            encode(static_input, 'hex') AS static_input \
     FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 ORDER BY step_seq) x";

async fn started_rows_of(observer: &Client, run: Uuid) -> StartedRows {
    let step_of_subject = step_of_subject(observer, run).await;
    let mut feed_events = Vec::new();
    let mut feed_groups = Vec::new();
    for row in observer
        .query(
            "SELECT events FROM perennial.perennial_feed_pending ORDER BY xact_id, seq",
            &[],
        )
        .await
        .expect("read the feed groups")
    {
        let events = decode_events(&row.get::<_, Vec<u8>>(0));
        let ours: Vec<&FeedEvent> = events.iter().filter(|event| event.other == run).collect();
        if ours.is_empty() {
            continue;
        }
        feed_groups.push(events.len());
        feed_events.extend(ours.iter().map(|event| {
            let step = step_of_subject[&event.subject];
            (event.kind, step, event.code, event.detail, event.number)
        }));
    }
    StartedRows {
        task_runs: texts(observer, TASK_ROWS, run).await,
        child_runs: texts(observer, CHILD_ROWS, run).await,
        steps: texts(observer, STEP_ROWS, run).await,
        feed_events,
        feed_groups,
    }
}

/// The step of each task run and child run that `run` started.
async fn step_of_subject(observer: &Client, run: Uuid) -> BTreeMap<Uuid, i32> {
    observer
        .query(
            "SELECT id, step_seq FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 \
             UNION ALL \
             SELECT id, parent_step_seq FROM perennial.perennial_workflow_runs \
             WHERE parent_workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the started subjects")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The step task runs and the child runs of a graph start pack the step
/// that started them.
async fn assert_the_starts_pack_their_steps(h: &GraphTestHarness) {
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::TaskRun(
                perennial_core_store::feed::event::TaskRunEvent::Sent {
                    origin: perennial_core_store::feed::event::RunOrigin::SentByRun {
                        step: Some(_),
                        ..
                    },
                    ..
                }
            )
        )),
        "a graph step task run packs its step: {events:?}"
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::Started {
                    origin: perennial_core_store::feed::event::RunOrigin::SentByRun {
                        step: Some(_),
                        ..
                    },
                    ..
                }
            )
        )),
        "a child run packs the step that started it: {events:?}"
    );
}

#[tokio::test]
async fn a_start_of_many_roots_at_once_writes_the_rows_of_the_start_of_one_root_per_slice() {
    let mut h = harness().await;
    let roots = usize::try_from(EQUALITY.tasks + EQUALITY.children).expect("a count");
    h.wake_up_options.max_starts_per_slice = 1;
    let one_by_one = h.start_graph(ONE_BY_ONE, 1, b"{}").await;
    for _slice in 0..roots {
        let _events = logged_wake_up(&h, ONE_BY_ONE).await;
    }
    h.wake_up_options.max_starts_per_slice = roots;
    let at_once = h.start_graph(AT_ONCE, 1, b"{}").await;
    let _events = logged_wake_up(&h, AT_ONCE).await;
    let observer = h.db.connect().await;
    let each = started_rows_of(&observer, one_by_one).await;
    let together = started_rows_of(&observer, at_once).await;
    assert_eq!(
        each.task_runs.len(),
        usize::try_from(EQUALITY.tasks).expect("a count")
    );
    assert_eq!(
        each.child_runs.len(),
        usize::try_from(EQUALITY.children).expect("a count")
    );
    assert_eq!(together.task_runs, each.task_runs);
    assert_eq!(together.child_runs, each.child_runs);
    assert_eq!(together.steps, each.steps);
    assert_eq!(
        together.feed_events, each.feed_events,
        "the same events in the same order"
    );
    assert_eq!(
        each.feed_groups,
        vec![1; roots],
        "a group per root, one at a time"
    );
    assert_eq!(
        together.feed_groups,
        vec![
            usize::try_from(EQUALITY.tasks).expect("a count"),
            usize::try_from(EQUALITY.children).expect("a count"),
        ],
        "a group per kind, at once"
    );
    assert_the_starts_pack_their_steps(&h).await;
    h.teardown().await;
}

/// The resume of a paused graph unparks its step tasks, which wait on one
/// route, and owes one notice on that route, not one notice per step task.
#[tokio::test]
async fn a_resume_that_unparks_step_tasks_of_one_route_owes_one_notice_on_it() {
    use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
    let h = harness().await;
    let run = h.start_graph(FEW_ROOTS, 1, b"{}").await;
    let _built = logged_wake_up(&h, FEW_ROOTS).await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let _pause_follow_up = logged_wake_up(&h, FEW_ROOTS).await;
    let observer = h.db.connect().await;
    let parked: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue \
             WHERE workflow_run_id = $1 AND state = 4",
            &[&run],
        )
        .await
        .expect("count the parked step tasks")
        .get(0);
    assert_eq!(parked, 2, "the two task roots are parked");
    h.command_applies(run, WorkflowRunCommandAction::Resume)
        .await;
    let resumed = logged_wake_up(&h, FEW_ROOTS).await;
    assert_eq!(
        runs_of(&resumed, ROOT_ROUTE_NOTICES_OWE),
        1,
        "one notice statement for the two unparked step tasks"
    );
    let waiting: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue \
             WHERE workflow_run_id = $1 AND state = 1",
            &[&run],
        )
        .await
        .expect("count the waiting step tasks")
        .get(0);
    assert_eq!(waiting, 2, "the step tasks wait to be claimed again");
    h.teardown().await;
}

fn deadlines_blueprint() -> GraphBlueprint {
    use std::time::Duration;

    use perennial_core_model::core::task::DeadlineScope;
    use perennial_core_store::history::enqueue::TaskSendDeadline;
    use perennial_core_store::workflow_engine::start::ChildRunDeadline;

    let mut timed_task = GraphTaskNodeSpec::new("t.a");
    timed_task.deadline = Some(TaskSendDeadline::AfterDue {
        duration: Duration::from_secs(25),
        scope: DeadlineScope::BeforeEveryAttempt,
    });
    let mut past_task = GraphTaskNodeSpec::new("t.a");
    past_task.deadline = Some(TaskSendDeadline::At {
        instant: chrono::DateTime::from_timestamp(1_000, 0).expect("a time"),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let mut timed_child = GraphChildNodeSpec::new("wf.child");
    timed_child.deadline = ChildRunDeadline::AfterDue(Duration::from_secs(90));
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "timed_task", timed_task, vec![]),
            GraphNodeSpec::task(2, "past_task", past_task, vec![]),
            GraphNodeSpec::child(3, "timed_child", timed_child, vec![]),
        ],
        end: GraphEndRule::all_of(
            None,
            vec![
                GraphEdge::ended(1),
                GraphEdge::ended(2),
                GraphEdge::ended(3),
            ],
        ),
    }
}

/// Graph task and child node deadlines are written to `perennial_task_runs`,
/// `perennial_attempt_queue`, and `perennial_workflow_runs`, and a past `At`
/// deadline fails the step immediately with `DEADLINE_PASSED_BEFORE_ATTEMPT`.
#[tokio::test]
async fn graph_task_and_child_node_deadlines_are_written_to_runs_and_entries() {
    let mut cfg = HarnessConfig::default();
    cfg.workflows
        .push(WorkflowSpecConfig::graph("wf.deadlines"));
    let mut h = GraphTestHarness::new(cfg).await;
    h.builders
        .register_fn("wf.deadlines", 1, |_| Ok(deadlines_blueprint()));
    let run = h.start_graph("wf.deadlines", 1, b"{}").await;
    let _ = logged_wake_up(&h, "wf.deadlines").await;
    let observer = h.db.connect().await;
    let task_row = observer
        .query_one(
            "SELECT extract(epoch FROM t.deadline - t.due_at)::float8, t.deadline_scope, \
                    a.deadline = t.deadline \
             FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_attempt_queue a ON a.task_run_id = t.id \
             WHERE t.workflow_run_id = $1 AND t.step_seq = 1",
            &[&run],
        )
        .await
        .expect("read timed task row");
    assert_eq!(task_row.get::<_, f64>(0), 25.0);
    assert_eq!(task_row.get::<_, Option<i16>>(1), Some(2));
    assert_eq!(task_row.get::<_, Option<bool>>(2), Some(true));
    let child_row = observer
        .query_one(
            "SELECT extract(epoch FROM deadline - due_at)::float8 \
             FROM perennial.perennial_workflow_runs \
             WHERE parent_workflow_run_id = $1 AND parent_step_seq = 3",
            &[&run],
        )
        .await
        .expect("read timed child row");
    assert_eq!(child_row.get::<_, f64>(0), 90.0);
    let past_state: i16 = observer
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND step_seq = 2",
            &[&run],
        )
        .await
        .expect("read past task step")
        .get(0);
    assert_eq!(past_state, 5, "past-deadline task step failed immediately");
    h.teardown().await;
}

/// A graph of one node whose deadline ends 300 years after its start: a time
/// that not every client reads.
fn late_node_blueprint(is_child: bool) -> GraphBlueprint {
    use std::time::Duration;

    use perennial_core_model::core::task::DeadlineScope;
    use perennial_core_store::history::enqueue::TaskSendDeadline;
    use perennial_core_store::workflow_engine::start::ChildRunDeadline;

    let length = Duration::from_secs(300 * 366 * 86_400);
    let node = if is_child {
        let mut spec = GraphChildNodeSpec::new("wf.child");
        spec.deadline = ChildRunDeadline::AfterDue(length);
        GraphNodeSpec::child(1, "late", spec, vec![])
    } else {
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.deadline = Some(TaskSendDeadline::AfterDue {
            duration: length,
            scope: DeadlineScope::BeforeEveryAttempt,
        });
        GraphNodeSpec::task(1, "late", spec, vec![])
    };
    GraphBlueprint {
        nodes: vec![node],
        end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1)]),
    }
}

/// A task node and a child node whose deadline is later than each client reads
/// quarantine their run with `GRAPH_BUILD_REFUSED` and the code
/// `DUE_TIME_OVER_MAXIMUM`, and start nothing. The node does not fail as one
/// whose deadline passed.
#[tokio::test]
async fn a_node_with_a_deadline_that_no_client_reads_quarantines_its_run() {
    use perennial_core_model::catalog::{QuarantineReason, WorkflowRunState};
    use perennial_core_store::workflow_engine::quarantine::{
        render_quarantine_detail, QuarantineDetail,
    };

    for (workflow, is_child) in [("wf.late_task", false), ("wf.late_child", true)] {
        let cfg = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(workflow));
        let mut h = GraphTestHarness::new(cfg).await;
        h.register_builder(workflow, 1, move |_| Ok(late_node_blueprint(is_child)));
        let run = h.start_graph(workflow, 1, b"{}").await;
        let _ = h.drive_until_quiescent(None, 20).await;

        let read = h.read_run(run, None).await;
        assert_eq!(read.run.state, WorkflowRunState::Quarantined, "{workflow}");
        assert_eq!(
            read.run.quarantine_reason,
            Some(QuarantineReason::GraphBuildRefused),
            "{workflow}"
        );
        let row =
            h.db.connect()
                .await
                .query_one(
                    "SELECT quarantine_detail, \
                        (SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1) \
                        + (SELECT count(*) FROM perennial.perennial_workflow_runs \
                           WHERE parent_workflow_run_id = $1) \
                     FROM perennial.perennial_workflow_runs WHERE id = $1",
                    &[&run],
                )
                .await
                .expect("read the run");
        let detail = QuarantineDetail::decode(row.get(0)).expect("the detail reads");
        let text = render_quarantine_detail(&detail);
        assert!(text.contains("DUE_TIME_OVER_MAXIMUM"), "{workflow}: {text}");
        assert_eq!(row.get::<_, i64>(1), 0, "{workflow}: the node started");
        h.teardown().await;
    }
}

const LIMITED_BATCH_GRAPH: &str = "wf.limited_batch";
const LIMITED_BATCH_CHILD: &str = "wf.child_refuse_batch";

fn limited_batch_blueprint() -> GraphBlueprint {
    let mut nodes = Vec::new();
    let mut end = Vec::new();
    for step in 1..=5 {
        nodes.push(GraphNodeSpec::task(
            step,
            format!("wait{step}"),
            GraphTaskNodeSpec::new("t.lim_wait"),
            vec![],
        ));
        end.push(GraphEdge::ended(step));
    }
    for step in 6..=8 {
        nodes.push(GraphNodeSpec::task(
            step,
            format!("refuse_task{step}"),
            GraphTaskNodeSpec::new("t.lim_refuse"),
            vec![],
        ));
        end.push(GraphEdge::ended(step));
    }
    for step in 9..=10 {
        nodes.push(GraphNodeSpec::child(
            step,
            format!("refuse_child{step}"),
            GraphChildNodeSpec::new(LIMITED_BATCH_CHILD),
            vec![],
        ));
        end.push(GraphEdge::ended(step));
    }
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, end),
    }
}

async fn limited_batch_harness() -> GraphTestHarness {
    use perennial_core_model::core::declarations::{
        RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    };

    const WAIT_LIMIT: &str = "lim.wait_batch";
    const REFUSE_LIMIT: &str = "lim.refuse_batch";
    const CHILD_REFUSE_LIMIT: &str = "lim.child_refuse_batch";

    let wait_binding = RunLimitBinding {
        limit_name: WAIT_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let refuse_binding = RunLimitBinding {
        limit_name: REFUSE_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let child_refuse_binding = RunLimitBinding {
        limit_name: CHILD_REFUSE_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let cfg = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: WAIT_LIMIT.to_owned(),
            initial_max_open: 2,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_run_limit(RunLimitDeclaration {
            name: REFUSE_LIMIT.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_run_limit(RunLimitDeclaration {
            name: CHILD_REFUSE_LIMIT.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_task("t.lim_wait", Some(wait_binding))
        .with_task("t.lim_refuse", Some(refuse_binding))
        .with_workflow(
            WorkflowSpecConfig::graph(LIMITED_BATCH_CHILD).with_run_limit(child_refuse_binding),
        )
        .with_workflow(WorkflowSpecConfig::graph(LIMITED_BATCH_GRAPH));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(LIMITED_BATCH_GRAPH, 1, |_| Ok(limited_batch_blueprint()));
    h
}

/// Ten limited roots (tasks and child workflows across WAIT and REFUSE limits)
/// arrive in one batched statement instead of ten sequential calls.
#[tokio::test]
async fn many_limited_roots_arrive_in_one_batch_statement() {
    let h = limited_batch_harness().await;
    let run = h.start_graph(LIMITED_BATCH_GRAPH, 1, b"{}").await;
    let events = logged_wake_up(&h, LIMITED_BATCH_GRAPH).await;
    assert_eq!(
        runs_of(&events, ROOT_LIMIT_ARRIVE_BATCH),
        1,
        "all 10 limited roots must arrive in 1 batched statement (was 10)"
    );
    let observer = h.db.connect().await;
    let row = observer
        .query_one(
            "SELECT count(*) FILTER (WHERE state = 1), count(*) FILTER (WHERE state = 6) \
             FROM perennial.perennial_attempt_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count attempt queue states");
    assert_eq!(
        row.get::<_, i64>(0),
        3,
        "2 from WAIT limit + 1 from task REFUSE limit"
    );
    assert_eq!(row.get::<_, i64>(1), 3, "3 queued on WAIT limit");
    let started_children: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs \
             WHERE parent_workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count started child runs")
        .get(0);
    assert_eq!(
        started_children, 1,
        "1 child admitted on child REFUSE limit"
    );
    let failed_steps: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND state = 5",
            &[&run],
        )
        .await
        .expect("count refused steps")
        .get(0);
    assert_eq!(
        failed_steps, 3,
        "2 tasks + 1 child refused on their REFUSE limits"
    );
    h.teardown().await;
}

/// A Stage 1 graph wake-up after build reads no `input` column, no lineage, and
/// no `perennial_schedule_names` subquery on either the probe or the slice lock.
#[tokio::test]
async fn stage1_graph_wake_up_skips_run_input_and_schedule_subquery() {
    let mut h = harness().await;
    h.wake_up_options.max_starts_per_slice = 1;
    let mut big_input = Vec::with_capacity(64 * 1024 + 16);
    big_input.extend_from_slice(br#"{"pad":""#);
    big_input.extend(std::iter::repeat_n(b'x', 64 * 1024));
    big_input.extend_from_slice(br#""}"#);
    let _run = h.start_graph(FEW_ROOTS, 1, &big_input).await;
    // First wake-up runs Stage 2 build and starts 1 of 4 roots.
    let _stage2 = logged_wake_up(&h, FEW_ROOTS).await;
    // Second wake-up runs Stage 1 slice for the next root.
    let stage1 = logged_wake_up(&h, FEW_ROOTS).await;
    assert_eq!(
        runs_of(&stage1, "graph_steps_probe_run_stage_on"),
        1,
        "Stage 1 probes scalar control columns once"
    );
    assert_eq!(
        runs_of(&stage1, "graph_steps_load_build_run_on"),
        0,
        "Stage 1 must not load the Stage 2 build row"
    );
    let run_reads_with_input = stage1
        .iter()
        .filter(|event| {
            matches!(
                event.field("statement"),
                Some("graph_steps_probe_run_stage_on" | "graph_steps_load_run_leaf_in")
            )
        })
        .filter(|event| {
            event.message.contains("r.input") || event.message.contains("perennial_schedule_names")
        })
        .count();
    assert_eq!(
        run_reads_with_input, 0,
        "Stage 1 run reads must omit r.input and perennial_schedule_names"
    );
    assert_eq!(
        runs_of(&stage1, "graph_steps_peek_open_task_attempts"),
        0,
        "an active Stage 1 slice with a started task step must not run PEEK_OPEN_TASK_ATTEMPTS"
    );
    h.teardown().await;
}
