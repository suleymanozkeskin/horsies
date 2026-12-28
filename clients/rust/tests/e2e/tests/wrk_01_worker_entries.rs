//! Scenario WRK-01: one CMP-01 batch program served by the Rust worker entry on every seat kind.
//!
//! The Python scenario parametrizes three worker entries (CLI, serve_async, serve_blocking) and interpreter options
//! (`-X dev -W default`). The Rust worker has one entry (`Client::serve` via `e2e-worker`) and no interpreter options;
//! every seat kind still runs, and every Python check that has a Rust counterpart is kept. The Python process checks
//! of `sys.flags.dev_mode` and `sys.warnoptions` have no Rust counterpart.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    Client, Origin, RunEndKind, RunId, SignalDelivery, SignalOutcome, StartOutcome, StepError,
    StepKind, WaitError, WorkerEntry, WorkerStateCode, sets::GraphRunEndReason,
};
use perennial_e2e::harness::{
    Scenario, WORKER_BOOT_BOUND, WorkerExit, live_worker_id, producer, wait_until, when_range_open,
};
use perennial_e2e::helpers::{
    AttemptsOfBody, check_attempts_match_ledger, wait_for_end, wait_for_open_step,
};
use perennial_e2e::invariants::{
    self, BodyKey, EffectSet, StepAddress, body_key, completed_text, failed_text, task_id,
};
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::worker_batch::{
    self as program, APPROVED, Batch, BatchReport, FulfilBatchRef, FulfilOrderRef,
    ISOLATED_PROCESSES, Order, OrderError, Packed, SEATS_PER_SHARED_PROCESS, Shipment,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::wrk_txn_helpers::{direct_child_pids, install_process_table, process_facts};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const APPROVER: &str = "ops";
const BATCH_ID: &str = "b1";
/// Configured child processes of the mixed worker: isolated, shared async and shared thread groups.
const WORKER_CHILD_PROCESSES: u32 = ISOLATED_PROCESSES + 2;
/// Seats of the worker profile: isolated, shared async, shared thread.
const WORKER_SEATS: (u32, u32, u32) = (
    ISOLATED_PROCESSES,
    SEATS_PER_SHARED_PROCESS,
    SEATS_PER_SHARED_PROCESS,
);

fn batch() -> Batch {
    Batch {
        batch_id: BATCH_ID.to_owned(),
        orders: vec![
            Order {
                order_id: "o1".to_owned(),
                items: vec!["a".to_owned(), "b".to_owned(), "c".to_owned()],
                damaged_item: None,
            },
            Order {
                order_id: "o2".to_owned(),
                items: vec!["d".to_owned(), "e".to_owned()],
                damaged_item: None,
            },
            Order {
                order_id: "o3".to_owned(),
                items: vec!["f".to_owned(), "g".to_owned(), "h".to_owned()],
                damaged_item: Some("g".to_owned()),
            },
        ],
    }
}

/// The specification of CMP-01: a damaged item fails PACK_FAILED; every other order ships.
fn expected_report(batch: &Batch) -> BatchReport {
    let shipped = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_none())
        .map(|order| order.order_id.clone())
        .collect();
    let failed = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_some())
        .map(|order| (order.order_id.clone(), "PACK_FAILED".to_owned()))
        .collect();
    BatchReport {
        batch_id: batch.batch_id.clone(),
        shipped,
        failed,
    }
}

fn expected_effects(batch: &Batch) -> EffectSet {
    let mut effects = EffectSet::new();
    let _ = effects.insert(
        "price".to_owned(),
        [batch.batch_id.clone()].into_iter().collect(),
    );
    let _ = effects.insert(
        "reserve".to_owned(),
        batch
            .orders
            .iter()
            .map(|order| order.order_id.clone())
            .collect(),
    );
    let mut pack = BTreeSet::new();
    for order in &batch.orders {
        for item in &order.items {
            if order.damaged_item.as_deref() != Some(item.as_str()) {
                let _ = pack.insert(format!("{}:{}", order.order_id, item));
            }
        }
    }
    let _ = effects.insert("pack".to_owned(), pack);
    let sound: BTreeSet<String> = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_none())
        .map(|order| order.order_id.clone())
        .collect();
    let _ = effects.insert("seal".to_owned(), sound.clone());
    let _ = effects.insert("ship".to_owned(), sound);
    let _ = effects.insert(
        "summary".to_owned(),
        [batch.batch_id.clone()].into_iter().collect(),
    );
    effects
}

fn expected_body_starts(batch: &Batch) -> BTreeMap<BodyKey, usize> {
    let mut starts = BTreeMap::new();
    let _ = starts.insert(body_key("price", batch.batch_id.as_str()), 2);
    let _ = starts.insert(body_key("summary", batch.batch_id.as_str()), 1);
    for order in &batch.orders {
        let _ = starts.insert(body_key("reserve", order.order_id.as_str()), 1);
        for item in &order.items {
            let _ = starts.insert(body_key("pack", &format!("{}:{}", order.order_id, item)), 1);
        }
    }
    for order in batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_none())
    {
        let _ = starts.insert(body_key("seal", order.order_id.as_str()), 1);
        let _ = starts.insert(body_key("ship", order.order_id.as_str()), 1);
    }
    starts
}

async fn order_runs(
    app: &Client,
    root: &FulfilBatchRef,
    batch: &Batch,
) -> BTreeMap<String, FulfilOrderRef> {
    let mut found = BTreeMap::new();
    for order in &batch.orders {
        let node = format!("order_{}", order.order_id);
        let what = format!("the run of node {node}");
        let run_id = wait_until(
            async || invariants::step_run_id(app, root, StepAddress::Node(node.as_str())).await,
            STEP_BOUND,
            &what,
        )
        .await;
        let workflow = invariants::workflow_id(run_id, &what);
        let _ = found.insert(order.order_id.clone(), program::fulfil_order_ref(workflow));
    }
    found
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "wrk01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let b = batch();
    install_process_table(&url)
        .await
        .expect("the process-fact table");
    let selection = Selection::standard(Program::WorkerBatch, mode);
    let worker = scenario
        .workers
        .start(selection, &format!("serve-{}", mode.name()), &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let worker_id = live_worker_id(&app, worker_pid).await;
    // The first snapshot of a worker declares its seats before any child process runs: wait for the
    // snapshot that reports every configured child process.
    let read_live_with_children = async || {
        let health = app.ops().health().await.expect("ops().health()");
        let live: Vec<_> = health
            .workers
            .into_iter()
            .filter_map(|entry| match entry {
                WorkerEntry::Reported(facts) if facts.state == WorkerStateCode::Live => Some(facts),
                WorkerEntry::Reported(_) | WorkerEntry::WithoutSnapshot { .. } => None,
            })
            .collect();
        // guarantee: X13
        assert_eq!(live.len(), 1, "live workers: {live:?}");
        (live[0].child_process_count == WORKER_CHILD_PROCESSES).then_some(live)
    };
    let live = wait_until(
        read_live_with_children,
        WORKER_BOOT_BOUND,
        &format!(
            "the live worker of pid {worker_pid} reporting {WORKER_CHILD_PROCESSES} child processes"
        ),
    )
    .await;
    let facts = &live[0];
    // guarantee: L14
    assert_eq!(facts.pid, worker_pid, "{facts:?}");
    // guarantee: D62p
    assert_eq!(facts.id, worker_id, "{facts:?}");
    let expected_profile = format!("wrk01-{}", mode.name());
    // guarantee: D64p
    assert_eq!(
        facts.profile.as_deref(),
        Some(expected_profile.as_str()),
        "{facts:?}"
    );
    assert_eq!(
        (
            facts.seats_isolated,
            facts.seats_shared_async,
            facts.seats_shared_thread,
        ),
        WORKER_SEATS,
        "{facts:?}"
    );
    assert_eq!(
        facts.child_process_count, WORKER_CHILD_PROCESSES,
        "{facts:?}"
    );
    let direct_children = direct_child_pids(worker_pid);
    assert_eq!(
        direct_children.len() as u32,
        WORKER_CHILD_PROCESSES,
        "{direct_children:?}"
    );

    let started =
        when_range_open(async || app.start(program::fulfil_batch_call(mode, batch())).await).await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the batch: {other:?}"),
    };
    let orders = order_runs(&app, &root, &b).await;
    for order_id in ["o1", "o2"] {
        let order_run = &orders[order_id];
        wait_for_open_step(
            &app,
            order_run,
            StepKind::WaitForFirst,
            &format!("order {order_id} waiting for approval"),
        )
        .await;
        let call = APPROVED.with_match_key(
            program::Approved {
                approver: APPROVER.to_owned(),
            },
            order_id,
        );
        match app.signal(order_run, call).await {
            SignalOutcome::Signaled(_) => {}
            other => panic!("signal to {order_id}: {other:?}"),
        }
    }

    let end = match wait_for_end(&app, &root, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the batch did not complete: {failure}"),
    };
    let expected = expected_report(&b);
    assert_eq!(end, expected, "the batch value");
    let expected_text = completed_text(&expected);
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &expected_text).await;

    let mut order_texts = BTreeMap::new();
    for order_id in ["o1", "o2"] {
        let expected_shipment = Shipment {
            order_id: order_id.to_owned(),
            approver: APPROVER.to_owned(),
        };
        let order_run = &orders[order_id];
        let order_end = wait_for_end(&app, order_run, STEP_BOUND).await;
        match order_end {
            Ok(found) => assert_eq!(found, expected_shipment, "order {order_id}"),
            Err(failure) => panic!("order {order_id} did not complete: {failure}"),
        }
        let text = completed_text(&expected_shipment);
        invariants::check_workflow_end(&app, order_run, RunEndKind::Completed, &text).await;
        let node = app
            .step(
                &root,
                format!("order_{order_id}"),
                program::fulfil_order_definition(),
            )
            .await
            .expect("the order node");
        match node.outcome {
            Some(Ok(value)) => assert_eq!(value, expected_shipment, "node order_{order_id}"),
            other => panic!("node order_{order_id}: outcome {other:?}"),
        }
        let _ = order_texts.insert(order_id.to_owned(), text);
    }
    let failed = OrderError::PackFailed {
        order_id: "o3".to_owned(),
    };
    let o3_run = &orders["o3"];
    let o3_end = wait_for_end(&app, o3_run, STEP_BOUND).await;
    match o3_end {
        Err(WaitError::Failed(found)) => assert_eq!(found, failed, "order o3"),
        other => panic!("order o3: {other:?}"),
    }
    let failed_text_o3 = failed_text(&failed);
    invariants::check_workflow_end(&app, o3_run, RunEndKind::Failed, &failed_text_o3).await;
    let node = app
        .step(
            &root,
            "order_o3".to_owned(),
            program::fulfil_order_definition(),
        )
        .await
        .expect("the order node o3");
    match node.outcome {
        Some(Err(StepError::Failed(found))) => assert_eq!(found, failed, "node order_o3"),
        other => panic!("node order_o3: outcome {other:?}"),
    }
    let _ = order_texts.insert("o3".to_owned(), failed_text_o3);

    let mut child_graphs = BTreeMap::new();
    let mut child_texts = BTreeMap::new();
    for order in &b.orders {
        let order_run = &orders[&order.order_id];
        let what = format!("{} made no child graph", order.order_id);
        let made = invariants::step_run_id(&app, order_run, StepAddress::Number(2)).await;
        let made = match made {
            Some(made) => made,
            None => panic!("{what}"),
        };
        let graph_id = invariants::workflow_id(made, &what);
        let graph = program::pack_order_ref(graph_id);
        if order.damaged_item.is_none() {
            let expected_packed = Packed {
                order_id: order.order_id.clone(),
                items: order.items.clone(),
            };
            let graph_end = wait_for_end(&app, &graph, Duration::ZERO).await;
            match graph_end {
                Ok(found) => assert_eq!(found, expected_packed, "{}", order.order_id),
                Err(failure) => panic!("{} pack_order did not complete: {failure}", order.order_id),
            }
            let text = completed_text(&expected_packed);
            invariants::check_workflow_end(&app, &graph, RunEndKind::Completed, &text).await;
            let _ = child_texts.insert(order.order_id.clone(), text);
        } else {
            let outcome = invariants::wait_now(&app, &graph).await;
            let is_end_join_not_met = |outcome: &invariants::Waited<program::PackOrderRef>| {
                matches!(
                    outcome,
                    Err(WaitError::NotCompleted(not_completed))
                        if matches!(
                            &not_completed.reason,
                            GraphRunEndReason::EndJoinNotMet(_)
                        )
                )
            };
            assert!(
                is_end_join_not_met(&outcome),
                "{}: {outcome:?}",
                order.order_id
            );
            let _waited = invariants::check_end_reads(
                &app,
                &graph,
                RunEndKind::Failed,
                is_end_join_not_met,
                &format!("{} pack_order", order.order_id),
            )
            .await;
            let text = invariants::read_text(&app, &graph).await;
            let _ = child_texts.insert(order.order_id.clone(), text);
        }
        let _ = child_graphs.insert(order.order_id.clone(), graph);
    }

    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        expected_text,
        "root: a fresh app read"
    );
    for order in &b.orders {
        assert_eq!(
            invariants::read_text(&fresh, &orders[&order.order_id]).await,
            order_texts[&order.order_id],
            "{}: a fresh app read",
            order.order_id
        );
    }
    for order in &b.orders {
        assert_eq!(
            invariants::read_text(&fresh, &child_graphs[&order.order_id]).await,
            child_texts[&order.order_id],
            "{} pack_order: a fresh app read",
            order.order_id
        );
    }
    fresh.close().await;

    invariants::check_effects_once(&url, &expected_effects(&b)).await;
    invariants::check_body_starts(&url, &expected_body_starts(&b)).await;

    let mut task_runs = Vec::new();
    let price_made = invariants::step_run_id(&app, &root, StepAddress::Node("price"))
        .await
        .expect("price made no run");
    let price_id = task_id(price_made, "price");
    task_runs.push(AttemptsOfBody {
        label: body_key("price", b.batch_id.as_str()),
        attempts: invariants::attempts(&app, &program::price_ref(price_id)).await,
    });
    let summary_made = invariants::step_run_id(&app, &root, StepAddress::Node("report"))
        .await
        .expect("report made no run");
    let summary_id = task_id(summary_made, "report");
    task_runs.push(AttemptsOfBody {
        label: body_key("summary", b.batch_id.as_str()),
        attempts: invariants::attempts(&app, &program::summarize_ref(summary_id)).await,
    });
    for order in &b.orders {
        let order_run = &orders[&order.order_id];
        let reserve_made = invariants::step_run_id(&app, order_run, StepAddress::Number(1))
            .await
            .expect("reserve made no run");
        let reserve_id = task_id(reserve_made, "reserve");
        task_runs.push(AttemptsOfBody {
            label: body_key("reserve", order.order_id.as_str()),
            attempts: invariants::attempts(&app, &program::reserve_ref(reserve_id)).await,
        });
        let graph = &child_graphs[&order.order_id];
        for item in &order.items {
            let node = format!("pack_{item}");
            let pack_made = invariants::step_run_id(&app, graph, StepAddress::Node(node.as_str()))
                .await
                .unwrap_or_else(|| panic!("{}:{item} pack made no run", order.order_id));
            let pack_id = task_id(pack_made, &format!("{}:{item}", order.order_id));
            task_runs.push(AttemptsOfBody {
                label: body_key("pack", &format!("{}:{}", order.order_id, item)),
                attempts: invariants::attempts(&app, &program::pack_item_ref(pack_id)).await,
            });
        }
        if order.damaged_item.is_none() {
            let seal_made = invariants::step_run_id(&app, graph, StepAddress::Node("seal"))
                .await
                .unwrap_or_else(|| panic!("{} seal made no run", order.order_id));
            let seal_id = task_id(seal_made, &format!("{} seal", order.order_id));
            task_runs.push(AttemptsOfBody {
                label: body_key("seal", order.order_id.as_str()),
                attempts: invariants::attempts(&app, &program::seal_ref(seal_id)).await,
            });
            let ship_made = invariants::step_run_id(&app, order_run, StepAddress::Number(4))
                .await
                .unwrap_or_else(|| panic!("{} ship made no run", order.order_id));
            let ship_id = task_id(ship_made, &format!("{} ship", order.order_id));
            task_runs.push(AttemptsOfBody {
                label: body_key("ship", order.order_id.as_str()),
                attempts: invariants::attempts(&app, &program::ship_ref(ship_id)).await,
            });
        }
    }
    check_attempts_match_ledger(&url, &task_runs, &[]).await;

    invariants::check_signals_once(
        &app,
        &orders["o1"],
        &[(
            SignalDelivery::Delivered,
            invariants::SignalResolution::Consumed,
        )],
    )
    .await;
    invariants::check_signals_once(
        &app,
        &orders["o2"],
        &[(
            SignalDelivery::Delivered,
            invariants::SignalResolution::Consumed,
        )],
    )
    .await;
    invariants::check_signals_once(&app, &orders["o3"], &[]).await;
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;
    for order in &b.orders {
        let order_run = &orders[&order.order_id];
        let node = app
            .step(
                &root,
                format!("order_{}", order.order_id),
                program::fulfil_order_definition(),
            )
            .await
            .expect("the order node");
        let step_number = node.facts.number();
        invariants::check_origin(
            &app,
            order_run,
            &Origin::SentByRun {
                run_id: RunId::Workflow(root.id().clone()),
                step: Some(step_number),
            },
        )
        .await;
        invariants::check_origin(
            &app,
            &child_graphs[&order.order_id],
            &Origin::SentByRun {
                run_id: RunId::Workflow(order_run.id().clone()),
                step: Some(2),
            },
        )
        .await;
    }
    invariants::check_no_stuck_run(&app).await;

    // Every task body ran in a direct child of the worker. The Python checks of interpreter options have no Rust
    // counterpart: the Rust worker has no interpreter.
    let facts = process_facts(&url, None).await.expect("the process facts");
    let mut counted: BTreeMap<(String, String), usize> = BTreeMap::new();
    for fact in &facts {
        *counted
            .entry((fact.body.clone(), fact.key.clone()))
            .or_insert(0) += 1;
    }
    let expected_counts = expected_body_starts(&b);
    assert_eq!(
        counted, expected_counts,
        "process facts: {counted:?}, expected {expected_counts:?}"
    );
    for fact in &facts {
        assert_ne!(fact.pid, worker_pid, "{fact:?}");
        assert_eq!(fact.ppid, worker_pid, "{fact:?}");
        assert!(direct_children.contains(&fact.pid), "{fact:?}");
    }

    let exit = scenario
        .workers
        .get(worker)
        .terminate()
        .expect("the stop of the worker");
    let worker_log = scenario.workers.get(worker).log_tail();
    match exit {
        WorkerExit::Code(code) => assert_eq!(code, 0, "worker exit code {code}: {worker_log}"),
        other => panic!("worker exit {other:?}"),
    }
    let leaked = scenario
        .workers
        .get(worker)
        .leaked_children()
        .expect("the leaked children of the worker");
    assert!(
        leaked.is_empty(),
        "the worker left child processes: {leaked:?}"
    );
    let health_after = app
        .ops()
        .health()
        .await
        .expect("ops().health() after the stop");
    for entry in health_after.workers {
        match entry {
            WorkerEntry::Reported(facts) => assert_eq!(facts.pid, worker_pid, "{facts:?}"),
            WorkerEntry::WithoutSnapshot { .. } => {
                panic!("a worker without a snapshot after the stop")
            }
        }
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => wrk_01_isolated,
        SharedAsync => wrk_01_shared_async,
        SharedThread => wrk_01_shared_thread,
    ]
);
