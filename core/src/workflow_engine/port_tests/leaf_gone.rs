//! A wake-up of a graph run that finds one leaf of its run gone.
//!
//! PostgreSQL aborts the transaction of a statement whose leaf is gone, and the
//! pool then refuses each later statement and the commit. So the wake-up rolls its
//! transaction back and answers that the run is absent, as it does for a run with no
//! row.
//!
//! Each test drops one leaf from another session and runs the wake-up on PostgreSQL.
//! [`drop_leaf`] checks that the leaf was there and is gone. The tests of the leaf of
//! the signals drop it before the wake-up begins its work. The wake-up reads the row
//! of its run once before its transaction, so the tests of the leaf of the run drop it
//! after that read.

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

use tokio_postgres::Client;
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildFuture, GraphBuilder, GraphEdge, GraphEndRule,
    GraphNodeSpec, GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::dropped_leaf::{drop_leaf, RUNS};
use crate::workflow_engine::port_tests::limit_key_locks::{
    config_with_a_keyed_task, KEYED_TASK, KEY_FIELD,
};
use crate::workflow_engine::port_tests::run_end_support::send_test_signal;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::MatchKeyRule;
use crate::workflow_engine::steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The graph of these tests, and the signal that its first node waits for.
const GRAPH: &str = "wf.signalled";
const GO: &str = "go";
/// The payload of the signal: an object with the key of the run limit.
const PAYLOAD: &[u8] = br#"{"tenant":"acme"}"#;

const SIGNALS: &str = "horsies_workflow_run_signals";
/// The first table that a wake-up reads after the row of its run.
const VERSIONS: &str = "horsies_workflow_versions";
/// The table that a wake-up of a run with no graph reads after [`VERSIONS`].
const INBOX: &str = "horsies_workflow_run_inbox";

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
        match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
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

/// A harness whose graph [`GRAPH`] is `graph`.
async fn harness_of(graph: fn() -> GraphBlueprint) -> GraphTestHarness {
    let signalled = WorkflowSpecConfig::graph(GRAPH).with_signal(GO, 8);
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

/// Begins the due wake-up of `run`, drops the leaf of its signals, and runs the
/// wake-up.
async fn wake_up_without_the_signals(
    h: &GraphTestHarness,
    run: Uuid,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    let begun = h.begin_next_wake_up_of(GRAPH).await;
    drop_leaf(h.db.client(), run, SIGNALS).await;
    run_wake_up(h, &begun).await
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
             LOCK TABLE horsies.{table} IN ACCESS EXCLUSIVE MODE",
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
