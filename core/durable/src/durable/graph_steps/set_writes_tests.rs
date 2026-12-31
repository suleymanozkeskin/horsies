//! The set writes of a graph wake-up:
//! - the build writes the rows of every node in one statement: the build's
//!   statements do not grow with the nodes that it does not start, and each
//!   row holds its node's kind, dependency count, static input and signal;
//! - the flush of a slice writes the rows of its changed steps in one
//!   statement, with an index probe and a fetch by row id per step in a
//!   generic plan, on a leaf never analyzed and after `ANALYZE`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::{Client, SimpleQueryMessage};
use uuid::Uuid;

use super::execute_graph_wake_up;
use super::step_flush::{changed_steps_update_sql, BUILT_STEPS_INSERT};
use crate::durable_test_support::graph_harness::{
    plain_stored, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::WorkflowStepState;
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::{CapturedEvent, LogCapture};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};

const GRAPH: &str = "wf.set_writes";
/// The same roots with [`WIDE_AFTER`] steps after them.
const WIDE_GRAPH: &str = "wf.set_writes_wide";
const APPROVAL: &str = "approval";
const APPROVAL_BUFFER: i32 = 8;
/// The root task nodes, each with a static input: steps 1 to 3.
const ROOT_TASKS: i32 = 3;
/// The signal wait root: step 4.
const SIGNAL_STEP: i32 = ROOT_TASKS + 1;
/// The second layer: step 5 + k waits for root task (k modulo the roots) + 1.
const LAYER_FIRST: i32 = SIGNAL_STEP + 1;
/// The second layer of [`GRAPH`].
const NARROW_AFTER: i32 = ROOT_TASKS;
/// The second layer of [`WIDE_GRAPH`].
const WIDE_AFTER: i32 = 60;
/// The match key of the signal wait root.
const MATCH_KEY: Uuid = Uuid::from_u128(0x5e7_0001);

fn static_input(root: i32) -> Vec<u8> {
    plain_stored(format!("{{\"root\":{root}}}").as_bytes())
}

/// Three root tasks with static inputs, a signal wait root with a match key,
/// and `after` tasks, each after one root task.
fn blueprint(after: i32) -> GraphBlueprint {
    let mut nodes = Vec::new();
    for root in 1..=ROOT_TASKS {
        let mut spec = GraphTaskNodeSpec::new("t.a");
        spec.static_input = Some(static_input(root));
        nodes.push(GraphNodeSpec::task(
            root,
            format!("root{root}"),
            spec,
            vec![],
        ));
    }
    let wait = GraphSignalWaitNodeSpec {
        signal_name: APPROVAL.to_owned(),
        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::Required,
        match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::Given {
            digest: MATCH_KEY,
        },
        until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
        publish_as: None,
    };
    nodes.push(GraphNodeSpec::signal_wait(
        SIGNAL_STEP,
        "wait",
        wait,
        vec![],
    ));
    let mut end = vec![GraphEdge::ended(SIGNAL_STEP)];
    for index in 0..after {
        let step = LAYER_FIRST + index;
        let root = vec![GraphEdge::succeeded((index % ROOT_TASKS) + 1)];
        nodes.push(GraphNodeSpec::task(
            step,
            format!("after{index}"),
            GraphTaskNodeSpec::new("t.a"),
            root,
        ));
        end.push(GraphEdge::succeeded(step));
    }
    GraphBlueprint {
        nodes,
        end: GraphEndRule::all_of(None, end),
    }
}

async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(APPROVAL, APPROVAL_BUFFER))
        .with_workflow(
            WorkflowSpecConfig::graph(WIDE_GRAPH).with_signal(APPROVAL, APPROVAL_BUFFER),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_| Ok(blueprint(NARROW_AFTER)));
    h.register_builder(WIDE_GRAPH, 1, |_| Ok(blueprint(WIDE_AFTER)));
    h
}

/// Runs the next wake-up of `workflow` with the statement log on; answers
/// its statement events.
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

/// The step rows of `run`: (step_seq, kind, state, remaining dependencies,
/// static input, signal name ids, match key digests).
type StepFacts = (
    i32,
    i16,
    i16,
    i16,
    Option<Vec<u8>>,
    Option<Vec<i32>>,
    Option<Vec<Uuid>>,
);

async fn step_facts(observer: &Client, run: Uuid) -> Vec<StepFacts> {
    observer
        .query(
            "SELECT step_seq, kind, state, remaining_dependencies, static_input, signal_name_ids, \
                    signal_match_key_digests \
             FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the steps")
        .iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
                row.get(6),
            )
        })
        .collect()
}

async fn approval_id(observer: &Client) -> i32 {
    observer
        .query_one(
            "SELECT s.signal_name_id FROM perennial.perennial_signal_names s \
             JOIN perennial.perennial_workflows w ON w.workflow_id = s.workflow_id \
             WHERE w.name = $1 AND s.name = $2",
            &[&GRAPH, &APPROVAL],
        )
        .await
        .expect("the signal name of the graph")
        .get(0)
}

#[tokio::test]
async fn a_graph_build_writes_the_rows_of_every_node_in_one_statement_with_their_inputs_and_signals(
) {
    let h = harness().await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let narrow = logged_wake_up(&h, GRAPH).await;
    let _wide_run = h.start_graph(WIDE_GRAPH, 1, b"{}").await;
    let wide = logged_wake_up(&h, WIDE_GRAPH).await;
    assert_eq!(
        wide.len(),
        narrow.len(),
        "a build of {WIDE_AFTER} unstarted steps runs the statements of a build of {NARROW_AFTER}"
    );
    assert_eq!(
        runs_of(&narrow, BUILT_STEPS_INSERT),
        1,
        "one insert writes every node"
    );
    let observer = h.db.connect().await;
    let approval = approval_id(&observer).await;
    let kinds: Vec<i16> = blueprint(NARROW_AFTER)
        .nodes
        .iter()
        .map(|node| node.kind.step_kind_code())
        .collect();
    let facts = step_facts(&observer, run).await;
    assert_eq!(facts.len(), kinds.len());
    for (step, kind, state, remaining, input, signals, keys) in facts {
        let index = usize::try_from(step - 1).expect("a step number");
        assert_eq!(kind, kinds[index], "step {step}");
        match step {
            root if root <= ROOT_TASKS => {
                assert_eq!(
                    (remaining, input, signals, keys),
                    (0, Some(static_input(root)), None, None)
                );
                assert_ne!(state, 1, "the build started root task {root}");
            }
            SIGNAL_STEP => {
                assert_eq!((remaining, input), (0, None));
                assert_eq!(
                    (signals, keys),
                    (Some(vec![approval]), Some(vec![MATCH_KEY]))
                );
                assert_ne!(state, 1, "the build started the signal wait");
            }
            after => {
                assert_eq!(
                    (remaining, input, signals, keys),
                    (1, None, None, None),
                    "step {after}"
                );
                assert_eq!(state, 1, "step {after} waits for its root");
            }
        }
    }
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The flush of the changed steps of a slice
// ---------------------------------------------------------------------------

/// A graph of one root task and [`NARROW_DEPENDENTS`] steps after it.
const FLUSH_NARROW: &str = "wf.flush_narrow";
/// A graph of one root task and [`WIDE_DEPENDENTS`] steps after it.
const FLUSH_WIDE: &str = "wf.flush_wide";
const NARROW_DEPENDENTS: i32 = 6;
const WIDE_DEPENDENTS: i32 = 40;
/// The start bound of a slice in these tests: the slice that ends the root
/// starts this many of its dependents and marks the others ready, so the root
/// and each dependent is a changed step.
const STARTS_PER_SLICE: usize = 2;
const CHANGED_STEPS_UPDATE: &str = "graph_steps_flush_changed_steps";
/// The step rows of other runs (one each, ids at the database clock) that
/// populate the leaf.
const OTHER_RUN_ROWS: i32 = 20_000;
const STEP_STATE_READY: i16 = WorkflowStepState::Ready as i16;
const STEP_STATE_STARTED: i16 = WorkflowStepState::Started as i16;

/// A root task (step 1) and `dependents` tasks after it (steps 2 to
/// `dependents + 1`); the run ends when every dependent succeeded.
fn fan_out_blueprint(dependents: i32) -> GraphBlueprint {
    let root = GraphNodeSpec::task(1, "root", GraphTaskNodeSpec::new("t.a"), vec![]);
    let after = (2..=dependents + 1).map(|step| {
        GraphNodeSpec::task(
            step,
            format!("after{step}"),
            GraphTaskNodeSpec::new("t.a"),
            vec![GraphEdge::succeeded(1)],
        )
    });
    let end = (2..=dependents + 1).map(GraphEdge::succeeded).collect();
    GraphBlueprint {
        nodes: std::iter::once(root).chain(after).collect(),
        end: GraphEndRule::all_of(None, end),
    }
}

async fn flush_harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(FLUSH_NARROW))
        .with_workflow(WorkflowSpecConfig::graph(FLUSH_WIDE));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(FLUSH_NARROW, 1, |_| {
        Ok(fan_out_blueprint(NARROW_DEPENDENTS))
    });
    h.register_builder(FLUSH_WIDE, 1, |_| Ok(fan_out_blueprint(WIDE_DEPENDENTS)));
    h.wake_up_options.max_starts_per_slice = STARTS_PER_SLICE;
    h
}

/// Every new session of the harness database plans each statement
/// generically; the harness gets a pool of new sessions.
async fn force_generic_plans(h: &mut GraphTestHarness) {
    let admin = h.db.connect().await;
    admin
        .batch_execute(
            "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET plan_cache_mode = force_generic_plan', \
             current_database()); END $$",
        )
        .await
        .expect("set the plan cache mode of the database");
    h.pool.close();
    h.pool = Arc::new(core_pool_for_test_url(h.db.url()));
    let mode: String =
        h.db.connect()
            .await
            .query_one("SHOW plan_cache_mode", &[])
            .await
            .expect("read the plan cache mode")
            .get(0);
    assert_eq!(mode, "force_generic_plan");
}

/// The steps leaf that holds the rows of `run`.
async fn steps_leaf_of(observer: &Client, run: Uuid) -> String {
    observer
        .query_one(
            "SELECT c.relname::text FROM perennial.perennial_workflow_run_steps s \
             JOIN pg_class c ON c.oid = s.tableoid \
             WHERE s.workflow_run_id = $1 LIMIT 1",
            &[&run],
        )
        .await
        .expect("the steps leaf of the run")
        .get(0)
}

/// `pg_class.reltuples` of `leaf`: -1 until the leaf is first analyzed.
async fn reltuples(observer: &Client, leaf: &str) -> f32 {
    observer
        .query_one(
            "SELECT reltuples FROM pg_class WHERE oid = ('perennial.' || $1::text)::regclass",
            &[&leaf],
        )
        .await
        .expect("the statistics of the leaf")
        .get(0)
}

/// The flushed facts of each step of `run`: (step_seq, state, its task run
/// is written, started_at is written, input_rank_bound is written).
type FlushedFacts = (i32, i16, bool, bool, bool);

async fn flushed_facts(observer: &Client, run: Uuid) -> Vec<FlushedFacts> {
    observer
        .query(
            "SELECT s.step_seq, s.state, \
                    s.task_run_id IS NOT NULL \
                        AND EXISTS (SELECT 1 FROM perennial.perennial_task_runs t WHERE t.id = s.task_run_id), \
                    s.started_at IS NOT NULL, s.input_rank_bound IS NOT NULL \
             FROM perennial.perennial_workflow_run_steps s WHERE s.workflow_run_id = $1 ORDER BY s.step_seq",
            &[&run],
        )
        .await
        .expect("read the flushed steps")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)))
        .collect()
}

async fn ready_rows(observer: &Client, run: Uuid) -> Vec<i32> {
    observer
        .query(
            "SELECT step_seq FROM perennial.perennial_workflow_run_ready_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the ready steps")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Starts and builds a run of `workflow`, ends its root task, then runs the
/// slice that takes the root's end with the statement log on; answers the run
/// and the slice's statement events.
async fn slice_after_the_root(h: &GraphTestHarness, workflow: &str) -> (Uuid, Vec<CapturedEvent>) {
    let run = h.start_graph(workflow, 1, b"{}").await;
    let _build = logged_wake_up(h, workflow).await;
    let root = begin_the_root_task_of(h, run).await;
    h.finish_running_attempt(&root, TaskHandlerOutcome::ok_bytes(b"null".to_vec()), None)
        .await;
    (run, logged_wake_up(h, workflow).await)
}

/// Claims and begins queued task attempts until the one of `run`, the only
/// task that its build started. The attempts of another run's slice (at most
/// [`STARTS_PER_SLICE`], queued before it) stay begun.
async fn begin_the_root_task_of(h: &GraphTestHarness, run: Uuid) -> RunningTestAttempt {
    for _ in 0..=STARTS_PER_SLICE {
        let attempt = h
            .claim_and_begin_one_task()
            .await
            .expect("a queued task attempt");
        if attempt.claimed.workflow_run_id == Some(run) {
            return attempt;
        }
    }
    panic!("the root task of {run} was not claimed after the earlier attempts");
}

#[tokio::test]
async fn a_slice_writes_its_changed_steps_in_one_statement_under_generic_plans_on_a_leaf_never_analyzed(
) {
    let mut h = flush_harness().await;
    force_generic_plans(&mut h).await;
    let (_narrow_run, narrow) = slice_after_the_root(&h, FLUSH_NARROW).await;
    let (wide_run, wide) = slice_after_the_root(&h, FLUSH_WIDE).await;
    assert_eq!(
        wide.len(),
        narrow.len(),
        "a slice that changes {WIDE_DEPENDENTS} steps after the root runs the statements of one \
         that changes {NARROW_DEPENDENTS}"
    );
    let flushes = runs_of(&wide, CHANGED_STEPS_UPDATE);
    assert!(flushes >= 1, "the slice flushes its changed steps");
    assert_eq!(flushes, runs_of(&narrow, CHANGED_STEPS_UPDATE));
    let observer = h.db.connect().await;
    let leaf = steps_leaf_of(&observer, wide_run).await;
    assert!(
        reltuples(&observer, &leaf).await < 0.0,
        "{leaf} was never analyzed"
    );
    let facts = flushed_facts(&observer, wide_run).await;
    let started: Vec<&FlushedFacts> = facts.iter().filter(|f| f.1 == STEP_STATE_STARTED).collect();
    let ready: Vec<i32> = facts
        .iter()
        .filter(|f| f.1 == STEP_STATE_READY)
        .map(|f| f.0)
        .collect();
    assert_eq!(started.len(), STARTS_PER_SLICE, "{facts:?}");
    for (step, _, task_run, started_at, rank_bound) in &started {
        assert!(
            *task_run && *started_at && *rank_bound,
            "started step {step}: {facts:?}"
        );
    }
    let expected_ready = usize::try_from(WIDE_DEPENDENTS).expect("a count") - STARTS_PER_SLICE;
    assert_eq!(ready.len(), expected_ready, "{facts:?}");
    for (step, state, task_run, started_at, rank_bound) in &facts {
        if *state == STEP_STATE_READY {
            assert!(
                !(*task_run || *started_at || *rank_bound),
                "ready step {step}"
            );
        }
    }
    assert_eq!(ready_rows(&observer, wide_run).await, ready);
    h.teardown().await;
}

/// Asserts that the generic plan of the changed steps update of `leaf`
/// probes the leaf's key once per step and fetches each row by its row id,
/// with no scan of the leaf.
async fn assert_probe_per_step(observer: &Client, leaf: &str, condition: &str) {
    let explain = format!(
        "EXPLAIN (GENERIC_PLAN, COSTS OFF) {}",
        changed_steps_update_sql(leaf)
    );
    // The simple query protocol: the statement's parameters stay unbound.
    let plan: Vec<String> = observer
        .simple_query(explain.as_str())
        .await
        .expect("explain the changed steps update")
        .iter()
        .filter_map(|message| {
            // `SimpleQueryMessage` is non-exhaustive: only its rows are read.
            let SimpleQueryMessage::Row(row) = message else {
                return None;
            };
            row.get(0).map(str::to_owned)
        })
        .collect();
    let text = plan.join("\n");
    assert!(
        !text.contains("Seq Scan"),
        "{condition}: a scan of the leaf\n{text}"
    );
    let probe = plan
        .iter()
        .any(|line| line.contains("Index Scan using") && line.contains(&format!(" on {leaf} r")));
    assert!(probe, "{condition}: no key probe of the leaf\n{text}");
    let fetch = format!("Tid Scan on {leaf} s");
    assert!(
        text.contains(&fetch),
        "{condition}: no fetch by row id\n{text}"
    );
    assert!(
        text.contains("Function Scan on u"),
        "{condition}: the probes are not driven by the arrays\n{text}"
    );
}

/// The graph whose first node, a sleep to a past time, ends in the build.
const SLEPT_GRAPH: &str = "wf.set_writes_slept";

/// A slice that writes the row of a step again gives no value to a step that ended before.
/// The row keeps the value that the slice of the end wrote.
#[tokio::test]
async fn a_later_write_of_an_ended_step_keeps_its_value() {
    let config = HarnessConfig::default().with_workflow(WorkflowSpecConfig::graph(SLEPT_GRAPH));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(SLEPT_GRAPH, 1, |_| {
        let past = GraphTimerTarget::until(chrono::Utc::now() - chrono::TimeDelta::minutes(5));
        let hour = GraphTimerTarget::after_duration(Duration::from_secs(3_600));
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(1, "past", past, vec![]),
                GraphNodeSpec::sleep(2, "long", hour, vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    let run = h.start_graph(SLEPT_GRAPH, 1, b"{}").await;
    let built = h.pump_one_wake_up(None).await.expect("the build");
    let observer = h.db.connect().await;
    let value = "SELECT envelope FROM perennial.perennial_workflow_run_steps \
                 WHERE workflow_run_id = $1 AND step_seq = 1";
    let written: Option<Vec<u8>> = observer
        .query_opt(value, &[&run])
        .await
        .expect("read the value")
        .unwrap_or_else(|| panic!("the build wrote no step: {built:?}"))
        .get(0);
    assert_eq!(written, Some(plain_stored(b"null")));

    let update = changed_steps_update_sql("perennial_workflow_run_steps");
    let again = format!(
        "PREPARE write_again AS {update}; \
         DO $do$ DECLARE s record; BEGIN \
         SELECT * INTO s FROM perennial.perennial_workflow_run_steps \
          WHERE workflow_run_id = '{run}' AND step_seq = 1; \
         EXECUTE format('EXECUTE write_again(%L, %L, ARRAY[1], ARRAY[%L]::int2[], \
             ARRAY[NULL]::uuid[], ARRAY[NULL]::uuid[], ARRAY[%L]::timestamptz[], \
             ARRAY[%L]::timestamptz[], ARRAY[%L]::timestamptz[], ARRAY[%L]::int4[], \
             ARRAY[%L]::int4[], ARRAY[0]::int2[], ARRAY[0]::int2[], ARRAY[0]::int2[], \
             ARRAY[NULL]::int4[], ARRAY[NULL]::int8[], ARRAY[NULL]::bytea[])', \
             s.workflow_run_id, s.retention_class_id, s.state, s.due_at, s.started_at, \
             s.ended_at, s.ended_rank, s.input_rank_bound); \
         END $do$"
    );
    observer
        .batch_execute(&again)
        .await
        .expect("write the row of the ended step again");

    let kept: Option<Vec<u8>> = observer
        .query_one(value, &[&run])
        .await
        .expect("read the value again")
        .get(0);
    assert_eq!(kept, written);
}

#[tokio::test]
async fn the_changed_steps_update_probes_the_key_and_fetches_by_row_id_per_step_in_a_generic_plan()
{
    let h = flush_harness().await;
    let run = h.start_graph(FLUSH_NARROW, 1, b"{}").await;
    let _build = logged_wake_up(&h, FLUSH_NARROW).await;
    let observer = h.db.connect().await;
    let leaf = steps_leaf_of(&observer, run).await;
    observer
        .batch_execute(&format!(
            "ALTER TABLE perennial.{leaf} SET (autovacuum_enabled = false); \
             SET plan_cache_mode = force_generic_plan"
        ))
        .await
        .expect("keep the leaf unanalyzed and plan generically");
    assert!(
        reltuples(&observer, &leaf).await < 0.0,
        "{leaf} was never analyzed"
    );
    assert_probe_per_step(&observer, &leaf, "the rows of one build, never analyzed").await;
    let _covered = perennial_core_store::test_support::partitions::covered_workflow_range(
        &h.pool,
        h.workflow_class_id,
        chrono::Utc::now(),
    )
    .await;
    let run_ids: Vec<Uuid> = (0..OTHER_RUN_ROWS)
        .map(|_| mint_task_id().expect("mint a run id"))
        .collect();
    let inserted = observer
        .execute(
            "INSERT INTO perennial.perennial_workflow_run_steps (workflow_run_id, step_seq, kind, state, \
                 retention_class_id, remaining_dependencies, succeeded_dependencies, \
                 failed_dependencies, span_id, wake_up_span_id) \
             SELECT ids.run_id, 1, 1, 1, $1, 0, 0, 0, \
                    perennial.perennial_mint_span_id(), perennial.perennial_mint_span_id() \
             FROM unnest($2::uuid[]) AS ids(run_id)",
            &[&h.workflow_class_id, &run_ids],
        )
        .await
        .expect("populate the leaf");
    let in_leaf: i64 = observer
        .query_one(&format!("SELECT count(*) FROM perennial.{leaf}"), &[])
        .await
        .expect("count the rows of the leaf")
        .get(0);
    assert!(
        u64::try_from(in_leaf).is_ok_and(|rows| rows > inserted),
        "the rows of the other runs went to {leaf}: {in_leaf} rows"
    );
    assert!(
        reltuples(&observer, &leaf).await < 0.0,
        "{leaf} was never analyzed"
    );
    assert_probe_per_step(
        &observer,
        &leaf,
        "20,000 rows of other runs, never analyzed",
    )
    .await;
    observer
        .batch_execute(&format!("ANALYZE perennial.{leaf}"))
        .await
        .expect("analyze the leaf");
    assert_probe_per_step(&observer, &leaf, "20,000 rows of other runs, analyzed").await;
    h.teardown().await;
}
