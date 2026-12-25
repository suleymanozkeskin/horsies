//! Scenario CTL-07: the refund desk, reruns of a task, a graph and a durable function.

use std::collections::BTreeSet;
use std::time::Duration;

use horsies::{
    CommandOutcome, KeyedRerunOutcome, Once, Origin, PageRequest, RerunOutcome, RunEndKind,
    RunFilter, RunId, RunSummary, RunningSteps, SendOutcome, StartOutcome, WaitAnswer, WaitError,
    WorkflowRef, WorkflowRunState,
    sets::{DurableRunEndReason, GraphRunEndReason, TaskRunEndReason, WorkflowRerunReason},
};
use horsies_e2e::harness::{Scenario, producer, wait_for_workers, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{self, body_key, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::refunds::{
    self as program, Done, Label, RefundBatchRef, RefundDeclined, RefundFlowRef, RefundTaskRef,
    Refunded,
};
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const MODE: Mode = Mode::SharedAsync;
const TASK: &str = "T1";
const GRAPH: &str = "G1";
const FLOW: &str = "D1";

struct Sources {
    task: Option<RefundTaskRef>,
    graph: Option<RefundBatchRef>,
    flow: Option<RefundFlowRef>,
}

async fn start_workflow<C: horsies::StartCall>(
    app: &horsies::Client,
    call: impl Fn() -> C,
) -> C::Run {
    match when_range_open(async || app.start(call()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("start workflow: {other:?}"),
    }
}

async fn wait_body_started(url: &str, stage: &str, key: &str, what: &str) {
    wait_until(
        async || {
            invariants::ledger_starts(url, Some(stage))
                .await
                .iter()
                .any(|start| start.key == key)
                .then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

async fn wait_task_end(
    app: &horsies::Client,
    run: &RefundTaskRef,
) -> Result<Refunded, WaitError<RefundDeclined, TaskRunEndReason>> {
    match app.wait(run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => Ok(value),
        Ok(WaitAnswer::StillOpen(open)) => {
            panic!(
                "task run {} did not end: still open in {:?}",
                run.id(),
                open.state
            )
        }
        Err(failure) => Err(failure),
    }
}

async fn run_sources(
    app: &horsies::Client,
    url: &str,
    with_task: bool,
    with_workflows: bool,
) -> Sources {
    let mut task = None;
    let mut graph = None;
    let mut flow = None;
    if with_task {
        let sent = when_range_open(async || {
            app.send(program::refund_task_call(
                MODE,
                Label {
                    label: TASK.to_owned(),
                },
            ))
            .await
        })
        .await;
        let ref_run = match sent {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("send refund task: {other:?}"),
        };
        match wait_task_end(app, &ref_run).await {
            Err(WaitError::Failed(RefundDeclined::RefundDeclined { label })) => {
                // guarantee: E11
                assert_eq!(label, TASK)
            }
            other => panic!("refund task source end: {other:?}"),
        }
        task = Some(ref_run);
    }
    if with_workflows {
        let graph_run = start_workflow(app, || {
            program::refund_batch_call(
                MODE,
                Label {
                    label: GRAPH.to_owned(),
                },
            )
        })
        .await;
        let flow_run = start_workflow(app, || {
            program::refund_flow_call(
                MODE,
                Label {
                    label: FLOW.to_owned(),
                },
            )
        })
        .await;
        wait_body_started(url, "flow", FLOW, "the flow step standing at its gate").await;
        let open_refused = app.rerun(&flow_run, "the flow is open").await;
        match open_refused {
            RerunOutcome::NotRerun(WorkflowRerunReason::RerunRefusedSourceNotEnded(_)) => {}
            other => panic!("rerun of an open flow: {other:?}"),
        }
        match app
            .cancel(&flow_run, RunningSteps::StopRunningSteps, "stop")
            .await
        {
            CommandOutcome::Applied { .. } => {}
            other => panic!("cancel flow: {other:?}"),
        }
        let graph_end = wait_for_end(app, &graph_run, STEP_BOUND).await;
        match graph_end {
            Err(WaitError::NotCompleted(not_completed)) => {
                // guarantee: E12
                assert!(
                    matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_)),
                    "graph source end: {:?}",
                    not_completed.reason
                )
            }
            other => panic!("graph source end: {other:?}"),
        }
        let flow_end = wait_for_end(app, &flow_run, STEP_BOUND).await;
        match flow_end {
            Err(WaitError::NotCompleted(not_completed)) => {
                // guarantee: T08p
                assert!(
                    matches!(&not_completed.reason, DurableRunEndReason::Cancelled(_)),
                    "flow source end: {:?}",
                    not_completed.reason
                )
            }
            other => panic!("flow source end: {other:?}"),
        }
        ledger::open_gate(url, &program::gate_name("flow", FLOW))
            .await
            .expect("open flow gate");
        graph = Some(graph_run);
        flow = Some(flow_run);
    }
    Sources { task, graph, flow }
}

async fn check_ended<W: WorkflowRef>(app: &horsies::Client, run: &W, end: RunEndKind) {
    let state = app
        .state(run)
        .await
        .unwrap_or_else(|reason| panic!("state of {}: {reason}", run.id()));
    match state.state {
        WorkflowRunState::Ended(ref ended) => {
            // guarantee: S4
            assert_eq!(ended.end, end, "{}: state {}", run.id(), state.state)
        }
        other => panic!("{}: state {other}", run.id()),
    }
}

async fn check_listed<W: WorkflowRef>(
    app: &horsies::Client,
    source: &W,
    expected: &[horsies::WorkflowRunId],
) {
    let page = app
        .ops()
        .list_runs(RunFilter::reruns_of(source), PageRequest::first(100))
        .await
        .unwrap_or_else(|reason| panic!("list reruns of {}: {reason}", source.id()));
    let listed: BTreeSet<String> = page
        .items
        .iter()
        .map(|item| RunSummary::run(item).to_string())
        .collect();
    let wanted: BTreeSet<String> = expected
        .iter()
        .map(|id| RunId::Workflow(id.clone()).to_string())
        .collect();
    assert_eq!(listed, wanted, "reruns of {}", source.id());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_07_reruns_of_a_failed_graph_and_a_cancelled_durable_run() {
    let mut scenario = Scenario::start(WORKER, "ctl07")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(Selection::standard(Program::Refunds, MODE), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(MODE), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let sources = run_sources(&app, &url, false, true).await;
    let graph_source = sources.graph.expect("the graph source");
    let flow_source = sources.flow.expect("the flow source");

    // The graph declines twice: a keyed rerun fails again, and the rerun of that rerun completes.
    let graph_rerun1 = match app
        .rerun_keyed(
            &graph_source,
            Once::keep("refund-g1", Duration::from_secs(3600)),
            "refund the batch",
        )
        .await
    {
        KeyedRerunOutcome::Rerun(rerun) => rerun.run,
        other => panic!("keyed rerun of the graph: {other:?}"),
    };
    let again = app
        .rerun_keyed(
            &graph_source,
            Once::keep("refund-g1", Duration::from_secs(3600)),
            "refund the batch",
        )
        .await;
    match again {
        KeyedRerunOutcome::Rerun(rerun) => {
            assert!(
                rerun.already_rerun,
                "the second keyed rerun is not already rerun"
            );
            assert_eq!(rerun.run.id(), graph_rerun1.id(), "the keyed rerun id");
        }
        other => panic!("second keyed rerun of the graph: {other:?}"),
    }
    let graph_end1 = wait_for_end(&app, &graph_rerun1, STEP_BOUND).await;
    match graph_end1 {
        Err(WaitError::NotCompleted(not_completed)) => assert!(
            matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_)),
            "graph rerun 1 end: {:?}",
            not_completed.reason
        ),
        other => panic!("graph rerun 1 end: {other:?}"),
    }
    let graph_rerun2 = match app.rerun(&graph_rerun1, "refund once more").await {
        RerunOutcome::Rerun(rerun) => rerun.run,
        other => panic!("rerun of graph rerun 1: {other:?}"),
    };
    match wait_for_end(&app, &graph_rerun2, STEP_BOUND).await {
        Ok(actual) => assert_eq!(
            actual,
            Refunded {
                label: GRAPH.to_owned()
            },
            "graph rerun 2 end"
        ),
        Err(failure) => panic!("graph rerun 2 end: {failure}"),
    }
    let flow_rerun = match app.rerun(&flow_source, "refund the flow").await {
        RerunOutcome::Rerun(rerun) => rerun.run,
        other => panic!("rerun of the flow: {other:?}"),
    };
    match wait_for_end(&app, &flow_rerun, STEP_BOUND).await {
        Ok(actual) => assert_eq!(
            actual,
            Done {
                stage: "flow".to_owned(),
                label: FLOW.to_owned()
            },
            "flow rerun end"
        ),
        Err(failure) => panic!("flow rerun end: {failure}"),
    }

    // A completed run cannot be rerun.
    match app.rerun(&graph_rerun2, "already done").await {
        RerunOutcome::NotRerun(WorkflowRerunReason::RerunRefusedSourceCompleted(_)) => {}
        other => panic!("rerun of a completed graph: {other:?}"),
    }
    match app.rerun(&flow_rerun, "already done").await {
        RerunOutcome::NotRerun(WorkflowRerunReason::RerunRefusedSourceCompleted(_)) => {}
        other => panic!("rerun of a completed flow: {other:?}"),
    }

    // Sources are unchanged; lineage reads RerunOf(source); the lists name the reruns.
    check_ended(&app, &graph_source, RunEndKind::Failed).await;
    check_ended(&app, &graph_rerun1, RunEndKind::Failed).await;
    check_ended(&app, &flow_source, RunEndKind::Cancelled).await;
    invariants::check_origin(
        &app,
        &graph_rerun1,
        &Origin::RerunOf {
            source: RunId::Workflow(graph_source.id().clone()),
        },
    )
    .await;
    invariants::check_origin(
        &app,
        &graph_rerun2,
        &Origin::RerunOf {
            source: RunId::Workflow(graph_rerun1.id().clone()),
        },
    )
    .await;
    invariants::check_origin(
        &app,
        &flow_rerun,
        &Origin::RerunOf {
            source: RunId::Workflow(flow_source.id().clone()),
        },
    )
    .await;
    check_listed(&app, &graph_source, &[graph_rerun1.id().clone()]).await;
    check_listed(&app, &graph_rerun1, &[graph_rerun2.id().clone()]).await;
    check_listed(&app, &flow_source, &[flow_rerun.id().clone()]).await;

    // What the bodies saw: the origin of each start.
    let effects = ledger::effects(&url).await.expect("effects");
    let mut origins: Vec<String> = effects
        .iter()
        .filter(|effect| effect.effect == "origin" && effect.key.starts_with(GRAPH))
        .map(|effect| effect.key.clone())
        .collect();
    origins.sort();
    assert_eq!(origins.len(), 3, "origin keys: {origins:?}");
    let expected_roots = [
        (format!("{GRAPH}:0:"), format!("{:?}", Origin::SentByCaller)),
        (
            format!("{GRAPH}:1:"),
            format!(
                "{:?}",
                Origin::RerunOf {
                    source: RunId::Workflow(graph_source.id().clone()),
                }
            ),
        ),
        (
            format!("{GRAPH}:2:"),
            format!(
                "{:?}",
                Origin::RerunOf {
                    source: RunId::Workflow(graph_rerun1.id().clone()),
                }
            ),
        ),
    ];
    for (prefix, expected_root) in &expected_roots {
        let matched: Vec<&String> = origins
            .iter()
            .filter(|key| key.starts_with(prefix))
            .collect();
        assert_eq!(matched.len(), 1, "{prefix}: {origins:?}");
        let suffix = matched[0]
            .split_once('|')
            .map(|(_, suffix)| suffix)
            .unwrap_or("");
        assert_eq!(suffix, expected_root, "origin key {}", matched[0]);
    }

    let origin_keys: BTreeSet<String> = effects
        .iter()
        .filter(|effect| effect.effect == "origin")
        .map(|effect| effect.key.clone())
        .collect();
    let origin_refs: Vec<&str> = origin_keys.iter().map(String::as_str).collect();
    let graph_keys = [GRAPH];
    let flow_keys = [FLOW];
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("refund", &graph_keys),
            ("flow", &flow_keys),
            ("origin", &origin_refs),
        ]),
    )
    .await;
    assert!(
        ledger::repeats(&url).await.expect("repeats").is_empty(),
        "the ledger holds repeats"
    );
    let starts = std::collections::BTreeMap::from([
        (body_key("pay", GRAPH), 3),
        (body_key("flow", FLOW), 2),
    ]);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ctl_07_a_rerun_of_a_failed_task_is_claimed_and_runs() {
    let mut scenario = Scenario::start(WORKER, "ctl07task")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let _worker = scenario
        .workers
        .start(Selection::standard(Program::Refunds, MODE), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(MODE), &url).expect("the app");
    wait_for_workers(&app, 1).await;
    let sources = run_sources(&app, &url, true, false).await;
    let task_source = sources.task.expect("the task source");
    let rerun1 = match app.rerun(&task_source, "refund again").await {
        RerunOutcome::Rerun(rerun) => rerun.run,
        other => panic!("rerun of the task: {other:?}"),
    };
    match wait_task_end(&app, &rerun1).await {
        Err(WaitError::Failed(RefundDeclined::RefundDeclined { label })) => {
            assert_eq!(label, TASK)
        }
        other => panic!("task rerun 1 end: {other:?}"),
    }
    let rerun2 = match app.rerun(&rerun1, "refund once more").await {
        RerunOutcome::Rerun(rerun) => rerun.run,
        other => panic!("rerun of task rerun 1: {other:?}"),
    };
    match wait_task_end(&app, &rerun2).await {
        Ok(actual) => assert_eq!(
            actual,
            Refunded {
                label: TASK.to_owned()
            },
            "task rerun 2 end"
        ),
        Err(failure) => panic!("task rerun 2 end: {failure:?}"),
    }
    invariants::check_task_origin(
        &app,
        &rerun2,
        &Origin::RerunOf {
            source: RunId::Task(rerun1.id().clone()),
        },
    )
    .await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
