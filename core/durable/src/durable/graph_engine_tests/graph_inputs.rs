//! Tests of the inputs of a graph's nodes and of its steps: a child node's input from an upstream value, the origin of the root in a child graph's build, the key of a step task run, and the version of a child run.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskExecContext, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use serde_json::json;
use std::sync::{Arc, Mutex};

/// A child node whose input is bound to the value of an upstream node gets
/// that value as its input field: the upstream task returns 7, the child
/// graph triples its input field `n`, and the root completes with 21.
#[tokio::test]
async fn a_child_node_takes_its_input_from_an_upstream_node_value() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!(7)));
    h.on_task("t.a", |ctx: &TaskExecContext| {
        let n = ctx.plain_json()["n"].as_i64().expect("the field n");
        TaskHandlerOutcome::ok_json(&json!(n * 3))
    });
    h.register_builder("wf.child", 1, |ctx| {
        let mut task = GraphTaskNodeSpec::new("t.a");
        // The stored input of the run is a stored input of its tree: the
        // node takes it as it is.
        task.static_input = Some(ctx.stored_input.clone());
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "triple", task, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        let mut child = GraphChildNodeSpec::new("wf.child");
        child.input_bindings.push(NodeInputBinding::NodeValue {
            field: "n".to_owned(),
            source_step_seq: 1,
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "up", GraphTaskNodeSpec::new("t.b"), vec![]),
                GraphNodeSpec::child(2, "call", child, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });

    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 80).await;

    let ended = h.read_run(run, None).await;
    let runs = h
        .db
        .client()
        .query(
            "SELECT id, state, quarantine_reason FROM perennial.perennial_workflow_runs ORDER BY depth",
            &[],
        )
        .await
        .expect("read the runs");
    let facts: Vec<(i16, Option<i16>)> = runs.iter().map(|r| (r.get(1), r.get(2))).collect();
    assert_eq!(ended.run.state, WorkflowRunState::Completed, "{facts:?}");
    assert_eq!(
        ended.result_or_error,
        Some(DecodedValue::Decoded(b"21".to_vec()))
    );
    h.teardown().await;
}

/// The build context of a child graph reads its own origin (a child start)
/// and the origin of its root (the caller's start), not its own origin twice.
#[tokio::test]
async fn a_child_graphs_build_context_reads_its_roots_origin() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    let seen: Arc<
        Mutex<
            Vec<(
                perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
                perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
            )>,
        >,
    > = Arc::default();
    let record = Arc::clone(&seen);
    h.register_builder("wf.child", 1, move |ctx| {
        record
            .lock()
            .expect("record")
            .push((ctx.origin.clone(), ctx.root_origin.clone()));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "leaf",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(
                1,
                "call",
                GraphChildNodeSpec::new("wf.child"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 80).await;

    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    assert_eq!(
        seen.lock().expect("seen").as_slice(),
        [(
            perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin::SentByRun {
                run: perennial_core_model::refusal::RunId::Workflow(
                    perennial_core_model::refusal::WorkflowRunId::new(run)
                ),
                step: Some(1),
            },
            perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin::SentByCaller,
        )]
    );
    h.teardown().await;
}

/// The step task run of a graph node carries no caller key: its key digest
/// and key text are null.
#[tokio::test]
async fn a_step_task_run_of_a_graph_carries_no_caller_key() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "step",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 40).await;
    let keys: Vec<(bool, bool)> =
        h.db.client()
            .query(
                "SELECT key_digest IS NULL, key_text IS NULL FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the step task runs")
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
    assert_eq!(keys, vec![(true, true)]);
    h.teardown().await;
}

/// The versions of the child runs of `run`, in step order.
async fn child_versions_of(h: &GraphTestHarness, run: uuid::Uuid) -> Vec<i16> {
    h.db.client()
        .query(
            "SELECT v.version FROM perennial.perennial_workflow_run_steps s \
             JOIN perennial.perennial_workflow_runs r ON r.id = s.child_workflow_run_id \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id \
             WHERE s.workflow_run_id = $1 AND s.child_workflow_run_id IS NOT NULL \
             ORDER BY s.step_seq",
            &[&run],
        )
        .await
        .expect("read the children")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The version that `run` records.
async fn version_of_run(h: &GraphTestHarness, run: uuid::Uuid) -> i16 {
    h.db.client()
        .query_one(
            "SELECT v.version FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = r.workflow_version_id WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the run")
        .get(0)
}

/// A graph child node starts the version that it names, or the newest
/// registered version when it names none; the parent keeps its own version,
/// and each run records its exact version.
#[tokio::test]
async fn a_graph_child_of_a_parent_on_an_older_version_runs_the_called_or_the_newest_version() {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig {
            version: 2,
            ..WorkflowSpecConfig::graph("wf.main")
        })
        .with_workflow(WorkflowSpecConfig {
            version: 2,
            ..WorkflowSpecConfig::graph("wf.child")
        });
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    for version in [1, 2] {
        h.register_builder("wf.child", version, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "leaf",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
    }
    h.register_builder("wf.main", 1, |_| {
        let mut called = GraphChildNodeSpec::new("wf.child");
        called.version = Some(1);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "newest", GraphChildNodeSpec::new("wf.child"), vec![]),
                GraphNodeSpec::child(2, "called", called, vec![]),
            ],
            end: GraphEndRule::all_of(
                Some(2),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
        })
    });
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.drive_until_quiescent(None, 120).await;

    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    let versions = child_versions_of(&h, run).await;
    assert_eq!(
        versions,
        vec![2, 1],
        "newest when none is named, else the named"
    );
    let parent_version = version_of_run(&h, run).await;
    assert_eq!(parent_version, 1, "the parent keeps its own version");
    h.teardown().await;
}

/// A child node that names no version pins the newest version registered at
/// the build: a later version registered before the step dispatches does not
/// change the child run's version.
#[tokio::test]
async fn a_child_node_with_no_version_pins_the_version_of_its_build() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    for version in [1, 2] {
        h.register_builder("wf.child", version, |_| {
            Ok(GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(
                    1,
                    "leaf",
                    GraphTaskNodeSpec::new("t.a"),
                    vec![],
                )],
                end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            })
        });
    }
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "up", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::child(
                    2,
                    "call",
                    GraphChildNodeSpec::new("wf.child"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        })
    });
    let run = h.start_graph("wf.main", 1, b"{}").await;
    let _ = h.pump_one_wake_up(None).await.expect("build wake-up");
    let later = HarnessConfig {
        workflows: vec![WorkflowSpecConfig {
            version: 2,
            ..WorkflowSpecConfig::graph("wf.child")
        }],
        ..HarnessConfig::default()
    };
    h.register(later)
        .await
        .expect("register version 2 of child");
    let _ = h.drive_until_quiescent(None, 80).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Completed
    );
    assert_eq!(
        child_versions_of(&h, run).await,
        vec![1],
        "the build pinned version 1 before version 2 was registered"
    );
    h.teardown().await;
}

/// Starts `workflow` version 1 of the harness with `started_at` as its start
/// call time.
async fn start_at(h: &GraphTestHarness, started_at: chrono::DateTime<chrono::Utc>) -> uuid::Uuid {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::enqueue_task::NoticeDrain;
    use perennial_core_store::workflow_engine::start::{
        prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
    };
    use perennial_core_store::workflow_engine::start_statement::{
        start_workflow, StartMode, StartWorkflowItemOutcome,
    };

    let mut item =
        WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, br#"{}"#.to_vec());
    item.started_at = Some(started_at);
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("the start");
    match started.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other @ StartWorkflowItemOutcome::Replayed { .. } => {
            panic!("expected a started run, got {other:?}")
        }
    }
}

/// The record of the task run of the step `node` of `run`.
async fn task_run_of_step(
    h: &GraphTestHarness,
    run: uuid::Uuid,
    node: &str,
) -> perennial_core_store::history::reads::TaskRunRecord {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::history_reads::read_task_run_detail;
    use perennial_core_store::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome};
    use perennial_core_store::history::reads::TaskReadOutcome;

    let step = match h
        .read_step(run, &StepSelector::ByNodeId(node.to_owned()), None)
        .await
    {
        WorkflowStepReadOutcome::Found(step) => step,
        other @ (WorkflowStepReadOutcome::StepNotRecordedYet
        | WorkflowStepReadOutcome::StepNotInGraph
        | WorkflowStepReadOutcome::NodeIdOnDurableFunctionRun
        | WorkflowStepReadOutcome::GraphNotBuiltYet
        | WorkflowStepReadOutcome::Absent(_)) => panic!("expected the step {node}, got {other:?}"),
    };
    let task_run_id = step.task_run_id.expect("the step has a task run");
    match read_task_run_detail(&h.pool, StatementLog::Off, task_run_id, None, None, None)
        .await
        .expect("the task run read")
    {
        TaskReadOutcome::Found(detail) => detail.run,
        other @ TaskReadOutcome::Absent { .. } => {
            panic!("expected the task run of {node}, got {other:?}")
        }
    }
}

/// A root step's task run stores the queue that its task registered for and
/// the priority of the task (or its override).
#[tokio::test]
async fn a_root_step_task_run_stores_its_queue_and_its_priority() {
    use perennial_core_store::history::reads::RunQueue;

    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::LeaveRunning);
    h.register_builder("wf.main", 1, |_| {
        let mut urgent = GraphTaskNodeSpec::new("t.a");
        urgent.priority_override = Some(7);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "plain", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "urgent", urgent, vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(2)]),
        })
    });
    let started_at = chrono::DateTime::from_timestamp_micros(
        (chrono::Utc::now() - chrono::Duration::seconds(30)).timestamp_micros(),
    )
    .expect("a time in range");
    let run = start_at(&h, started_at).await;
    let _report = h.drive_until_quiescent(None, 40).await;

    let plain = task_run_of_step(&h, run, "plain").await;
    let urgent = task_run_of_step(&h, run, "urgent").await;

    assert!(plain.sent_at >= started_at && urgent.sent_at >= started_at);
    assert_eq!(plain.queue, RunQueue::Named("default".to_owned()));
    assert_eq!(urgent.queue, RunQueue::Named("default".to_owned()));
    assert_eq!(plain.priority, 50);
    assert_eq!(urgent.priority, 7);
    h.teardown().await;
}

/// Two starts of one workflow with no run id and no key make two runs.
#[tokio::test]
async fn two_concurrent_starts_with_no_id_and_no_key_make_two_runs() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });

    let (first, second) = tokio::join!(
        h.start_graph("wf.main", 1, br#"{}"#),
        h.start_graph("wf.main", 1, br#"{}"#),
    );

    assert_ne!(first, second);
    let runs: i64 = count_of_runs(&h).await;
    assert_eq!(runs, 2);
    h.teardown().await;
}

/// The number of workflow runs of the harness database.
async fn count_of_runs(h: &GraphTestHarness) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the runs")
        .get(0)
}
