//! A wake-up of a graph run that finds one leaf of its run gone.

use crate::durable::child_cascade::ChildCommand;
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::durable_test_support::limit_key_locks::{
    config_with_a_keyed_task, KEYED_TASK, KEY_FIELD,
};
use crate::durable_test_support::run_end::send_test_signal;
use chrono::{TimeDelta, Utc};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::keys::MatchKeyRule;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::published_values::{
    read_workflow_published_value, ReadWorkflowPublishedValueOutcome,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendDeadline;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphBuildContext, GraphBuildFuture, GraphBuildUserError,
    GraphBuilder, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeKind, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::port_tests::dropped_leaf::{
    assert_no_read_of_the_leaves, drop_leaf, is_of_a_step_change_with_no_table,
    repeat_the_end_of_a_step, take_the_feed_table_away, RUNS,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::Client;
use uuid::Uuid;

/// The graph of these tests, and the signal that its first node waits for.
const GRAPH: &str = "wf.signalled";

const GO: &str = "go";

/// The payload of the signal: an object with the key of the run limit.
const PAYLOAD: &[u8] = br#"{"tenant":"acme"}"#;

/// The name under which a node publishes its output.
const TOTAL: &str = "total";

/// The workflow of a child run.
const CHILD: &str = "wf.child";

/// The time of a sleep that does not end before the clock moves.
const AN_HOUR: Duration = Duration::from_secs(3_600);

const SIGNALS: &str = "perennial_workflow_run_signals";

const STEPS: &str = "perennial_workflow_run_steps";

const OUTCOMES: &str = "perennial_workflow_run_step_outcomes";

const PUBLISHED_VALUES: &str = "perennial_workflow_run_published_values";

const EVENTS: &str = "perennial_workflow_run_events";

const WAKE_UPS: &str = "perennial_workflow_run_wake_ups";

const TASK_RUN_ENDS: &str = "perennial_task_run_ends";

/// The first table that a wake-up reads after the row of its run.
const VERSIONS: &str = "perennial_workflow_versions";

/// The table that a wake-up of a run with no graph reads after [`VERSIONS`].
const INBOX: &str = "perennial_workflow_run_inbox";

/// The longest time that a test waits for the wake-up to reach a locked table: far
/// above the time of the few statements before it.
const LOCK_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// The time between two looks at the sessions of the server.
const LOOK_AGAIN_AFTER: Duration = Duration::from_millis(20);

/// The node 1, which waits for the signal [`GO`].
fn wait_for_go() -> GraphNodeSpec {
    let wait = GraphSignalWaitNodeSpec {
        signal_name: GO.to_owned(),
        match_key_rule: MatchKeyRule::NotTaken,
        match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
        until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
        publish_as: None,
    };
    GraphNodeSpec::signal_wait(1, "go", wait, vec![])
}

/// The node 2, a task that ends after the signal came.
fn gate() -> GraphNodeSpec {
    GraphNodeSpec::task(2, "gate", GraphTaskNodeSpec::new("t.a"), vec![])
}

/// The signal wait and the gate. The output of the run is the payload of the signal.
fn gives_the_payload_as_its_output() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![wait_for_go(), gate()],
        end: GraphEndRule::all_of(
            Some(1),
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
    }
}

/// The signal wait, the gate, and the task `consumer` after both, which takes the
/// payload of the signal as its field `field`; the empty name is the whole input.
fn hands_the_payload_to(mut consumer: GraphTaskNodeSpec, field: &str) -> GraphBlueprint {
    consumer.input_bindings.push(NodeInputBinding::NodeValue {
        field: field.to_owned(),
        source_step_seq: 1,
    });
    let after_both = vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)];
    GraphBlueprint {
        nodes: vec![
            wait_for_go(),
            gate(),
            GraphNodeSpec::task(3, "consumer", consumer, after_both),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(3)]),
    }
}

/// The graph of the one node `node`, which has the number 1 and must succeed.
fn of_one_node(node: GraphNodeSpec) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![node],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
    }
}

/// One task that publishes its output as [`TOTAL`].
fn publishes_its_output() -> GraphBlueprint {
    let mut task = GraphTaskNodeSpec::new("t.a");
    task.publish_as = Some(TOTAL.to_owned());
    of_one_node(GraphNodeSpec::task(1, "publishes", task, vec![]))
}

/// The signal wait, which publishes the payload of the signal as [`TOTAL`].
fn publishes_the_payload() -> GraphBlueprint {
    let mut wait = wait_for_go();
    match &mut wait.kind {
        GraphNodeKind::SignalWait(spec) => spec.publish_as = Some(TOTAL.to_owned()),
        other @ (GraphNodeKind::Task(_)
        | GraphNodeKind::ChildWorkflow(_)
        | GraphNodeKind::Sleep(_)
        | GraphNodeKind::Join) => panic!("the first node waits for a signal, not {other:?}"),
    }
    of_one_node(wait)
}

/// One task, which must succeed.
fn needs_one_task() -> GraphBlueprint {
    let task = GraphTaskNodeSpec::new("t.a");
    of_one_node(GraphNodeSpec::task(1, "only", task, vec![]))
}

/// Two tasks, and both must succeed.
fn needs_two_tasks() -> GraphBlueprint {
    let task = |step_seq: i32, node_id: &str| {
        GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new("t.a"), vec![])
    };
    GraphBlueprint {
        nodes: vec![task(1, "first"), task(2, "second")],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
    }
}

/// Two tasks. The second one starts after the end of the first one, and takes its
/// outcome.
fn binds_the_outcome_of_the_first_task() -> GraphBlueprint {
    let mut second = GraphTaskNodeSpec::new("t.b");
    second.input_bindings.push(NodeInputBinding::NodeOutcome {
        field: "first".to_owned(),
        source_step_seq: 1,
    });
    let after_the_first = vec![GraphEdge::ended(1)];
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::task(2, "second", second, after_the_first),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
    }
}

/// One sleep until `target`.
fn sleeps(target: GraphTimerTarget) -> GraphBlueprint {
    of_one_node(GraphNodeSpec::sleep(1, "nap", target, vec![]))
}

/// One sleep whose due time passed: it ends at its start.
fn sleeps_until_the_past() -> GraphBlueprint {
    sleeps(GraphTimerTarget::until(Utc::now() - TimeDelta::minutes(5)))
}

/// One child run of [`CHILD`].
fn runs_a_child() -> GraphBlueprint {
    let child = GraphChildNodeSpec::new(CHILD);
    of_one_node(GraphNodeSpec::child(1, "child", child, vec![]))
}

/// A harness whose graph [`GRAPH`] is `graph`.
async fn harness_of(graph: fn() -> GraphBlueprint) -> GraphTestHarness {
    let signalled = WorkflowSpecConfig::graph(GRAPH)
        .with_signal(GO, 8)
        .with_published_value(TOTAL);
    let config = config_with_a_keyed_task().with_workflow(signalled);
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(GRAPH, 1, move |_ctx| Ok(graph()));
    h
}

/// Runs the begun wake-up `begun`.
async fn run_wake_up(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    Box::pin(execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        begun,
        &h.builders,
        h.wake_up_options.clone(),
        None,
    ))
    .await
}

/// Begins the due wake-up of `run`, drops its leaf of `table`, and runs the wake-up.
async fn wake_up_without(
    h: &GraphTestHarness,
    run: Uuid,
    table: &str,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    drop_leaf(h.db.client(), run, table).await;
    run_wake_up(h, &begun).await
}

/// As [`wake_up_without`], for the leaf of the signals.
async fn wake_up_without_the_signals(
    h: &GraphTestHarness,
    run: Uuid,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    wake_up_without(h, run, SIGNALS).await
}

/// Starts a run of [`GRAPH`] and runs its build.
async fn built_run(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    run
}

/// Runs the next task attempt, which ends with `outcome`.
async fn run_one_task(h: &GraphTestHarness, outcome: TaskHandlerOutcome) {
    let attempt = h.claim_and_begin_one_task().await.expect("an attempt");
    h.finish_running_attempt(&attempt, outcome, None).await;
}

/// The end of an attempt that fails.
fn fails() -> TaskHandlerOutcome {
    TaskHandlerOutcome::fail("USER_ERR", "no")
}

/// Checks that the wake-up answered that the run is absent, and no broker error.
fn assert_run_absent(outcome: &Result<GraphWakeUpOutcome, BrokerError>) {
    assert!(
        matches!(outcome, Ok(GraphWakeUpOutcome::RunAbsent)),
        "the wake-up of a run whose leaf is gone: {outcome:?}"
    );
}

/// Returns when a session of the server waits for a lock of the session `holder`.
async fn until_one_waits_for(observer: &Client, holder: i32) {
    let looks = async {
        loop {
            let waits: bool = observer
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_stat_activity a \
                                    WHERE $1 = ANY(pg_blocking_pids(a.pid)))",
                    &[&holder],
                )
                .await
                .expect("read the sessions")
                .get(0);
            if waits {
                return;
            }
            tokio::time::sleep(LOOK_AGAIN_AFTER).await;
        }
    };
    tokio::time::timeout(LOCK_WAIT_LIMIT, looks)
        .await
        .expect("the wake-up waits for the table that the test locked");
}

/// Runs the begun wake-up `begun` of `run`, and drops the leaf of the run after the
/// wake-up read its row and before it reads `table`. Another session locks `table`
/// first, so the wake-up waits there, with no transaction, until the leaf is gone.
/// Each lock wait of that session ends after [`LOCK_WAIT_LIMIT`]: a drop that another
/// session blocks fails the test.
async fn wake_up_that_loses_its_run_before_it_reads(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
    run: Uuid,
    table: &str,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    let dropper = h.db.connect().await;
    let holder: i32 = dropper
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("the session that locks the table")
        .get(0);
    dropper
        .batch_execute(&format!(
            "BEGIN; SET LOCAL lock_timeout = {}; \
             LOCK TABLE perennial.{table} IN ACCESS EXCLUSIVE MODE",
            LOCK_WAIT_LIMIT.as_millis()
        ))
        .await
        .expect("lock the table");
    let drops_the_leaf = async {
        until_one_waits_for(h.db.client(), holder).await;
        drop_leaf(&dropper, run, RUNS).await;
        dropper
            .batch_execute("COMMIT")
            .await
            .expect("commit the drop");
    };
    let (outcome, ()) = tokio::join!(run_wake_up(h, begun), drops_the_leaf);
    outcome
}

/// A built run whose signal came and whose gate has ended: the wake-up that takes the
/// end of the gate is due, and its slice is the first one that needs the payload.
async fn run_that_needs_the_payload(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let sent = send_test_signal(h, run, GRAPH, GO, PAYLOAD).await;
    let _accepted = sent.expect("the signal is accepted");
    let _took_it = h
        .pump_one_wake_up(None)
        .await
        .expect("the wake-up that takes the signal");
    let gate = h.claim_and_begin_one_task().await.expect("the gate");
    let ended = TaskHandlerOutcome::ok_bytes(b"1".to_vec());
    h.finish_running_attempt(&gate, ended, None).await;
    run
}

// ---------------------------------------------------------------------------
// The leaf of the run
// ---------------------------------------------------------------------------

/// The run was paused before its build, so the wake-up applies the command of its
/// inbox in a transaction of its own. The leaf of the run is dropped before that
/// transaction, whose first statement `graph_steps_load_run_leaf_in` meets it.
#[tokio::test]
async fn a_command_before_the_build_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    h.command_applies(run, WorkflowRunCommandAction::Pause)
        .await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;

    let outcome = wake_up_that_loses_its_run_before_it_reads(&h, &begun, run, INBOX).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// A graph builder that drops the leaf of the run that it builds.
struct DropsTheLeafOfItsRun {
    dropper: Client,
}

impl GraphBuilder for DropsTheLeafOfItsRun {
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        Box::pin(async move {
            drop_leaf(&self.dropper, ctx.workflow_run_id, RUNS).await;
            Ok(gives_the_payload_as_its_output())
        })
    }
}

/// The leaf of the run is dropped while the builder of the app runs. The transaction
/// of the build meets it at its first statement, `graph_steps_load_run_leaf_in`.
#[tokio::test]
async fn a_build_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let mut h = harness_of(gives_the_payload_as_its_output).await;
    let builder = DropsTheLeafOfItsRun {
        dropper: h.db.connect().await,
    };
    let _builders = h.builders.register(GRAPH, 1, Arc::new(builder));
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;

    let outcome = run_wake_up(&h, &begun).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The graph of the run is built. The leaf of the run is dropped before the
/// transaction of the slice, whose first statement `graph_steps_load_run_leaf_in`
/// meets it.
#[tokio::test]
async fn a_slice_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = run_that_needs_the_payload(&h).await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;

    let outcome = wake_up_that_loses_its_run_before_it_reads(&h, &begun, run, VERSIONS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the signals
// ---------------------------------------------------------------------------

/// The wait of the run is open, and its signal is in the inbox. The slice reads the
/// signal in its leaf (`graph_steps_read_signal_row`), which is gone: it deletes no
/// item of the inbox.
#[tokio::test]
async fn a_signal_whose_leaf_is_gone_at_its_match_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let sent = send_test_signal(&h, run, GRAPH, GO, PAYLOAD).await;
    let _accepted = sent.expect("the signal is accepted");

    let outcome = wake_up_without_the_signals(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The build starts the signal wait, which looks for a buffered signal
/// (`graph_steps_find_buffered_signal`) in a leaf that is gone: the wait does not
/// open.
#[tokio::test]
async fn a_signal_wait_whose_signals_leaf_is_gone_at_its_start_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;

    let outcome = wake_up_without_the_signals(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The consumer starts, and its input binds the payload of the signal
/// (`graph_steps_load_signal_payloads`), whose leaf is gone: the consumer does not
/// start, and the run is not quarantined.
#[tokio::test]
async fn a_node_that_binds_a_payload_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(|| hands_the_payload_to(GraphTaskNodeSpec::new("t.b"), "order")).await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without_the_signals(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// Every step has ended, and the output of the run is the payload of the signal
/// (`graph_steps_load_signal_payload`), whose leaf is gone: the run does not complete
/// with no output.
#[tokio::test]
async fn a_run_whose_output_is_a_payload_with_no_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without_the_signals(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The consumer runs under a limit whose key is a field of its whole input, the
/// payload of the signal. The slice reads the payload for the lock of the key
/// (`graph_steps_load_signal_payload`) before every start, and its leaf is gone.
#[tokio::test]
async fn a_limit_key_in_a_payload_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(|| {
        let mut keyed = GraphTaskNodeSpec::new(KEYED_TASK);
        keyed.run_limit_key_field = Some(KEY_FIELD.to_owned());
        hands_the_payload_to(keyed, "")
    })
    .await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without_the_signals(&h, run).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the steps
// ---------------------------------------------------------------------------

/// The slice reads the rows of the steps (`graph_steps_load_all_steps`), whose leaf is
/// gone. It takes no item of the inbox.
#[tokio::test]
async fn a_slice_whose_steps_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without(&h, run, STEPS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The build writes the rows of the steps last (`graph_steps_insert_built_steps`), and
/// their leaf is gone. The start of the gate and the open wait are not written.
#[tokio::test]
async fn a_build_whose_steps_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;

    let outcome = wake_up_without(&h, run, STEPS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the task run ends, which the read of the step values names
// ---------------------------------------------------------------------------

/// The consumer starts, and its input binds the outcome of the signal wait
/// (`graph_steps_load_step_values`), whose leaf is gone: the consumer does not start.
#[tokio::test]
async fn a_node_that_binds_an_outcome_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(|| hands_the_payload_to(GraphTaskNodeSpec::new("t.b"), "order")).await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The key of the run limit of the consumer comes from the outcome of the signal wait.
/// The slice reads it (`graph_steps_load_step_values`) before every start, and its leaf is
/// gone.
#[tokio::test]
async fn a_limit_key_from_an_outcome_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(|| {
        let mut keyed = GraphTaskNodeSpec::new(KEYED_TASK);
        keyed.run_limit_key_field = Some(KEY_FIELD.to_owned());
        hands_the_payload_to(keyed, "")
    })
    .await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// Every step has ended, and the slice reads the outcome of the output node
/// (`graph_steps_load_step_values`), whose leaf is gone: the run does not complete with no
/// output.
#[tokio::test]
async fn a_run_whose_output_has_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = run_that_needs_the_payload(&h).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The only task failed, so the end rule cannot hold. The failure of the run names the
/// error of the task (`graph_steps_load_step_values`), whose leaf is gone: the run does not
/// fail with no cause.
#[tokio::test]
async fn a_run_that_fails_by_its_end_rule_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(needs_one_task).await;
    let run = built_run(&h).await;
    run_one_task(&h, fails()).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// One task failed while the other one ran, so the run is in its ending. The other one
/// ended, and the drain ends the run with the error of the failed task
/// (`graph_steps_load_step_values`), whose leaf is gone.
#[tokio::test]
async fn a_drained_run_whose_outcomes_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(needs_two_tasks).await;
    let run = built_run(&h).await;
    let failing = h.claim_and_begin_one_task().await.expect("one task");
    let running = h.claim_and_begin_one_task().await.expect("the other task");
    h.finish_running_attempt(&failing, fails(), None).await;
    let _enters_its_ending = h
        .pump_one_wake_up(None)
        .await
        .expect("the wake-up that takes the failure");
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Ending
    );
    let ended = TaskHandlerOutcome::ok_bytes(b"1".to_vec());
    h.finish_running_attempt(&running, ended, None).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the outcomes: the writes
// ---------------------------------------------------------------------------

/// The open wait takes its signal, and the slice writes the outcome of the wait
/// (`graph_steps_insert_step_outcome`) into a leaf that is gone: the signal is not
/// consumed.
#[tokio::test]
async fn a_signal_whose_wait_has_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = built_run(&h).await;
    let sent = send_test_signal(&h, run, GRAPH, GO, PAYLOAD).await;
    let _accepted = sent.expect("the signal is accepted");

    let outcome = wake_up_without(&h, run, OUTCOMES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The signal came before the build. The wait takes it at its start, and its outcome
/// (`graph_steps_insert_step_outcome`) has no leaf: the run is not built.
#[tokio::test]
async fn a_buffered_signal_whose_wait_has_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let sent = send_test_signal(&h, run, GRAPH, GO, PAYLOAD).await;
    let _accepted = sent.expect("the signal is accepted");

    let outcome = wake_up_without(&h, run, OUTCOMES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The deadline of the task passed before its start, so the start fails the step at
/// once. Its outcome (`graph_steps_insert_step_outcome`) has no leaf.
#[tokio::test]
async fn a_step_that_fails_at_its_start_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(|| {
        let mut late = GraphTaskNodeSpec::new("t.a");
        late.deadline = Some(TaskSendDeadline::At {
            instant: Utc::now() - TimeDelta::minutes(5),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        of_one_node(GraphNodeSpec::task(1, "late", late, vec![]))
    })
    .await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;

    let outcome = wake_up_without(&h, run, OUTCOMES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The child run completed, and its output becomes the outcome of its step
/// (`graph_steps_insert_step_outcome`), whose leaf is gone.
#[tokio::test]
async fn the_output_of_a_child_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let mut h = harness_of(runs_a_child).await;
    h.register_builder(CHILD, 1, |_ctx| Ok(sleeps_until_the_past()));
    let run = built_run(&h).await;
    let child = h.pump_one_wake_up(None).await.expect("the child");
    assert!(
        matches!(child, (_, GraphWakeUpOutcome::Completed { .. })),
        "the child completes in its first wake-up: {child:?}"
    );

    let outcome = wake_up_without(&h, run, OUTCOMES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The due time of the sleep passed before its start, so the sleep ends at its start.
/// Its outcome (`graph_steps_insert_ended_wait_outcomes`) has no leaf.
#[tokio::test]
async fn a_sleep_that_ends_at_its_start_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(sleeps_until_the_past).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;

    let outcome = wake_up_without(&h, run, OUTCOMES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The due time of an open sleep passed. The slice ends the sleep, and its outcome
/// (`graph_steps_insert_ended_wait_outcomes`) has no leaf.
#[tokio::test]
async fn a_due_sleep_with_no_outcomes_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(|| sleeps(GraphTimerTarget::after_duration(AN_HOUR))).await;
    h.install_test_clock().await;
    let run = built_run(&h).await;
    h.advance_clock(3_601).await;

    let outcome = wake_up_without(&h, run, OUTCOMES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaves of the causes: the events, and the task run ends
// ---------------------------------------------------------------------------

/// The child run was cancelled, and stores no error. Its cause is in its events
/// (`end_hooks_resolve_ending_event`), whose leaf is gone: the step of the child does
/// not fail with no cause. That read gives the answer itself, with no read of the leaves
/// after the rollback.
#[tokio::test]
async fn a_cancelled_child_with_no_events_leaf_answers_that_the_run_is_absent() {
    let mut h = harness_of(runs_a_child).await;
    h.register_builder(CHILD, 1, |_ctx| {
        Ok(sleeps(GraphTimerTarget::after_duration(AN_HOUR)))
    });
    let run = built_run(&h).await;
    let children = "SELECT id FROM perennial.perennial_workflow_runs \
                    WHERE parent_workflow_run_id = $1";
    let child = h.db.client().query_one(children, &[&run]).await;
    let child: Uuid = child.expect("the one child of the run").get(0);
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(child, cancel).await;
    let ended = h.pump_one_wake_up(None).await.expect("the child");
    assert!(
        matches!(ended, (_, GraphWakeUpOutcome::Cancelled { .. })),
        "the child ends cancelled: {ended:?}"
    );

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    assert_no_read_of_the_leaves(&h.pool);
    h.teardown().await;
}

/// The second task binds the outcome of the first one, which its item says ended
/// cancelled. The cause of a cancelled step is in the end of its task run
/// (`cancel_causes_read_task_run_stoppers`), whose leaf is gone: the second task does
/// not start.
#[tokio::test]
async fn a_node_that_binds_a_cancel_cause_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(binds_the_outcome_of_the_first_task).await;
    let run = built_run(&h).await;
    run_one_task(&h, TaskHandlerOutcome::ok_bytes(b"1".to_vec())).await;
    let says_cancelled = "UPDATE perennial.perennial_workflow_run_inbox SET outcome_kind = 3 \
                          WHERE workflow_run_id = $1 AND kind = 1";
    let changed = h.db.client().execute(says_cancelled, &[&run]).await;
    assert_eq!(changed.expect("change the item of the end"), 1);

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the events: the writes, which name the table of the feed groups too
// ---------------------------------------------------------------------------

/// The run was paused by its parent before its build. The wake-up applies the pause in a
/// transaction of its own, and its event (`durable_insert_workflow_event_with_feed`) has
/// no leaf.
#[tokio::test]
async fn a_pause_by_the_parent_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(needs_one_task).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    h.deliver_from_a_parent(run, ChildCommand::Pause).await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The build starts a sleep, whose start has an event of its own
/// (`step_events_record_step_changes`), and the leaf of the events is gone.
#[tokio::test]
async fn a_build_whose_events_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(|| sleeps(GraphTimerTarget::after_duration(AN_HOUR))).await;
    let run = h.start_graph(GRAPH, 1, b"{}").await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The due time of an open sleep passed. The event of its end
/// (`step_events_record_step_changes`) has no leaf.
#[tokio::test]
async fn a_due_sleep_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(|| sleeps(GraphTimerTarget::after_duration(AN_HOUR))).await;
    h.install_test_clock().await;
    let run = built_run(&h).await;
    h.advance_clock(3_601).await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// Every leaf of the run is there, and the table of the feed groups is missing. The event
/// of the due sleep meets the same SQLSTATE as with no leaf of the events, and the
/// wake-up gives the failure of the statement: the run is not absent.
#[tokio::test]
async fn a_due_sleep_with_no_feed_table_gives_the_failure_of_its_statement() {
    let h = harness_of(|| sleeps(GraphTimerTarget::after_duration(AN_HOUR))).await;
    h.install_test_clock().await;
    let _run = built_run(&h).await;
    h.advance_clock(3_601).await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    take_the_feed_table_away(h.db.client()).await;

    let outcome = run_wake_up(&h, &begun).await;

    assert!(
        matches!(&outcome, Err(error) if is_of_a_step_change_with_no_table(error)),
        "the wake-up of a run whose leaves are all there: {outcome:?}"
    );
    h.teardown().await;
}

/// The open wait takes its signal, and the event of the consumed signal
/// (`durable_insert_workflow_event_with_feed`) has no leaf.
#[tokio::test]
async fn a_consumed_signal_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(gives_the_payload_as_its_output).await;
    let run = built_run(&h).await;
    let sent = send_test_signal(&h, run, GRAPH, GO, PAYLOAD).await;
    let _accepted = sent.expect("the signal is accepted");

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The end of the task is in the inbox two times. The slice drops the second one with an
/// event (`durable_insert_workflow_event_with_feed`), which has no leaf.
#[tokio::test]
async fn a_repeated_step_end_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(needs_two_tasks).await;
    let run = built_run(&h).await;
    let ended = h.claim_and_begin_one_task().await.expect("one task");
    let output = TaskHandlerOutcome::ok_bytes(b"1".to_vec());
    h.finish_running_attempt(&ended, output, None).await;
    let step_of_the_end = "SELECT step_seq FROM perennial.perennial_workflow_run_inbox \
                           WHERE workflow_run_id = $1 AND kind = 1";
    let item = h.db.client().query_one(step_of_the_end, &[&run]).await;
    let step_seq: i32 = item.expect("the one item of the end").get(0);
    repeat_the_end_of_a_step(h.db.client(), run, step_seq).await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The run was cancelled, and its child goes on. The drain releases the step of the child
/// with events (`step_events_record_released_children`) that have no leaf.
#[tokio::test]
async fn a_released_child_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(|| {
        let mut child = GraphChildNodeSpec::new(CHILD);
        child.when_parent_ends = ChildAtParentEnd::KeepRunning;
        of_one_node(GraphNodeSpec::child(1, "child", child, vec![]))
    })
    .await;
    let run = built_run(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// One task failed while the other one runs, so the slice moves the run to its ending.
/// `perennial_enter_workflow_ending` looks for the leaf of the events, and raises an
/// exception of its own when it is gone.
#[tokio::test]
async fn a_run_that_enters_its_ending_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(needs_two_tasks).await;
    let run = built_run(&h).await;
    let failing = h.claim_and_begin_one_task().await.expect("one task");
    let _running = h.claim_and_begin_one_task().await.expect("the other task");
    h.finish_running_attempt(&failing, fails(), None).await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The task ended, and with it the run. `perennial_end_workflow_run` raises an exception for
/// the missing leaf of the events.
#[tokio::test]
async fn the_end_of_a_run_with_no_events_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(needs_one_task).await;
    let run = built_run(&h).await;
    run_one_task(&h, TaskHandlerOutcome::ok_bytes(b"1".to_vec())).await;

    let outcome = wake_up_without(&h, run, EVENTS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the wake-up records
// ---------------------------------------------------------------------------

/// As the test of the end with no events leaf, for the leaf of the wake-up records.
#[tokio::test]
async fn the_end_of_a_run_with_no_wake_ups_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(needs_one_task).await;
    let run = built_run(&h).await;
    run_one_task(&h, TaskHandlerOutcome::ok_bytes(b"1".to_vec())).await;

    let outcome = wake_up_without(&h, run, WAKE_UPS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The builder of the app fails, which quarantines the run in a transaction of its own.
/// `perennial_quarantine_workflow_run` raises an exception for the missing leaf of the
/// wake-up records.
#[tokio::test]
async fn a_quarantine_with_no_wake_ups_leaf_answers_that_the_run_is_absent() {
    let mut h = harness_of(needs_one_task).await;
    h.register_builder(GRAPH, 1, |_ctx| {
        Err(GraphBuildUserError::new("the builder fails"))
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;

    let outcome = wake_up_without(&h, run, WAKE_UPS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The wake-ups of a run that completes do not read whether the leaves are there.
#[tokio::test]
async fn the_wake_ups_of_a_run_that_completes_send_no_read_of_the_leaves() {
    let h = harness_of(needs_one_task).await;
    let _run = built_run(&h).await;
    run_one_task(&h, TaskHandlerOutcome::ok_bytes(b"1".to_vec())).await;
    let begun = h.begin_next_wake_up_of(GRAPH).await;

    let outcome = run_wake_up(&h, &begun).await;

    assert!(
        matches!(outcome, Ok(GraphWakeUpOutcome::Completed { .. })),
        "{outcome:?}"
    );
    assert_no_read_of_the_leaves(&h.pool);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The leaf of the published values
// ---------------------------------------------------------------------------

/// The task ended, and the slice publishes its output
/// (`graph_steps_upsert_published_value`) into a leaf that is gone.
#[tokio::test]
async fn an_output_published_with_no_published_values_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(publishes_its_output).await;
    let run = built_run(&h).await;
    run_one_task(&h, TaskHandlerOutcome::ok_bytes(b"1".to_vec())).await;

    let outcome = wake_up_without(&h, run, PUBLISHED_VALUES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The open wait takes its signal and publishes the payload
/// (`graph_steps_upsert_published_value`) into a leaf that is gone.
#[tokio::test]
async fn a_payload_published_with_no_published_values_leaf_answers_that_the_run_is_absent() {
    let h = harness_of(publishes_the_payload).await;
    let run = built_run(&h).await;
    let sent = send_test_signal(&h, run, GRAPH, GO, PAYLOAD).await;
    let _accepted = sent.expect("the signal is accepted");

    let outcome = wake_up_without(&h, run, PUBLISHED_VALUES).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The drain of a graph run when a queued task run's ends leaf is missing
// ---------------------------------------------------------------------------

/// The run is cancelled while its queued task has not begun. The window of its
/// `perennial_task_run_ends` leaf is no longer covered by maintenance and the
/// leaf is gone: the drain rolls back and answers that the run is absent
/// instead of waiting for its inbox with no end.
#[tokio::test]
async fn a_graph_drain_whose_task_run_ends_leaf_is_gone_answers_that_the_run_is_absent() {
    let h = harness_of(needs_one_task).await;
    h.install_test_clock().await;
    let run = built_run(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;
    h.advance_clock(3 * 86_400).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;

    assert_run_absent(&outcome);
    h.teardown().await;
}

/// The run is cancelled while its queued task has not begun, and today's
/// `perennial_task_run_ends` leaf is missing in a window that maintenance covers:
/// the drain re-arms with a due time instead of answering absent or waiting
/// forever for its inbox, and ends the run cancelled once maintenance creates
/// the leaf.
#[tokio::test]
async fn a_graph_drain_whose_task_run_ends_leaf_is_not_made_yet_re_arms_and_ends_after_maintenance()
{
    use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
    use perennial_core_store::history::commands::CoverageOptions;

    let h = harness_of(needs_one_task).await;
    h.install_test_clock().await;
    let run = built_run(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    h.command_applies(run, cancel).await;

    let outcome = wake_up_without(&h, run, TASK_RUN_ENDS).await;
    assert!(
        matches!(outcome, Ok(GraphWakeUpOutcome::ReArmed { .. })),
        "drain must re-arm for a covered missing leaf: {outcome:?}"
    );

    let _report =
        ensure_partition_coverage(&h.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("maintenance recreates today end leaf");
    h.advance_clock(60).await;

    let ended = h
        .pump_one_wake_up(None)
        .await
        .expect("drain after maintenance");
    assert!(
        matches!(ended, (_, GraphWakeUpOutcome::Cancelled { .. })),
        "run must end cancelled after maintenance: {ended:?}"
    );
    h.teardown().await;
}

/// The value that a task step published is on the end row of its task run. When that row is
/// gone, the read names the task run: the run published the value, and the value is not
/// absent.
#[tokio::test]
async fn a_published_value_whose_task_run_end_is_gone_names_that_task_run() {
    let h = harness_of(publishes_its_output).await;
    let run = built_run(&h).await;
    let output = TaskHandlerOutcome::ok_bytes(b"1".to_vec());
    run_one_task(&h, output).await;
    let _publishes = h.pump_one_wake_up(None).await.expect("the end of the run");
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.read_run(run, None).await.run.retention_class_id,
    };
    let read = || read_workflow_published_value(&h.pool, StatementLog::Off, location, TOTAL, None);
    let before = read().await.expect("the published value");
    assert!(
        matches!(before, ReadWorkflowPublishedValueOutcome::Found(_)),
        "{before:?}"
    );

    let removed =
        h.db.client()
            .query_one(
                "DELETE FROM perennial.perennial_task_run_ends e \
                 USING perennial.perennial_workflow_run_steps s \
                 WHERE s.workflow_run_id = $1 AND e.task_run_id = s.task_run_id \
                 RETURNING e.task_run_id",
                &[&run],
            )
            .await
            .expect("remove the end of the task run");
    let task_run_id: Uuid = removed.get(0);
    assert_eq!(
        read().await.expect("an answer"),
        ReadWorkflowPublishedValueOutcome::WorkEndGone { task_run_id }
    );
    h.teardown().await;
}
