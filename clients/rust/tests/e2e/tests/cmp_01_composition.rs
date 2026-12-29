//! Scenario CMP-01 (composition): a graph of durable orders packing through child graphs survives a worker kill.

use std::collections::{BTreeMap, BTreeSet};

use perennial::{
    AttemptEnd, AttemptFacts, Client, Origin, RunEndKind, RunId, SignalDelivery, SignalOutcome,
    StartOutcome, StepError, StepFacts, StepKind, WaitError, WorkflowFailureCause,
    WorkflowRunEndCause, sets::GraphRunEndReason,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{last_wake_up_suspended, wait_for_end};
use perennial_e2e::invariants::{
    self, BodyKey, EffectSet, StepAddress, body_key, completed_text, effect_set, failed_text,
    task_id, workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::fulfilment::{
    self as program, Approved, Batch, BatchReport, FulfilOrderRef, ItemDamaged, Order, OrderError,
    PACK_GATE, Packed, Plan, Shipment,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const APPROVER: &str = "ops";
const BATCH_ID: &str = "b1";
const GATED_BODIES_AT_KILL: usize = 3;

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

fn expected_report() -> BatchReport {
    BatchReport {
        batch_id: BATCH_ID.to_owned(),
        shipped: ["o1", "o2"].into_iter().map(str::to_owned).collect(),
        failed: vec![("o3".to_owned(), "PACK_FAILED".to_owned())],
    }
}

fn expected_effects() -> EffectSet {
    let pack_keys: Vec<String> = batch()
        .orders
        .iter()
        .flat_map(|order| {
            order
                .items
                .iter()
                .filter(move |item| Some(item.as_str()) != order.damaged_item.as_deref())
                .map(move |item| format!("{}:{item}", order.order_id))
        })
        .collect();
    let pack_refs: Vec<&str> = pack_keys.iter().map(String::as_str).collect();
    effect_set(&[
        ("price", &[BATCH_ID]),
        ("reserve", &["o1", "o2", "o3"]),
        ("pack", &pack_refs),
        ("seal", &["o1", "o2"]),
        ("ship", &["o1", "o2"]),
        ("summary", &[BATCH_ID]),
    ])
}

fn selection_for(plan: Plan) -> Selection {
    match plan {
        Plan::Isolated => Selection::standard(Program::FulfilmentIsolated, Mode::Isolated),
        Plan::SharedAsync => Selection::standard(Program::FulfilmentSharedAsync, Mode::SharedAsync),
        Plan::SharedThread => {
            Selection::standard(Program::FulfilmentSharedThread, Mode::SharedThread)
        }
        Plan::Mixed => Selection::standard(Program::FulfilmentMixed, Mode::Isolated),
    }
}

async fn suspended_in_child_step(app: &Client, run: &FulfilOrderRef) -> bool {
    let steps = invariants::steps(app, run).await;
    let child_open = steps
        .iter()
        .any(|step| matches!(step, StepFacts::Open(open) if open.number == 2));
    child_open && last_wake_up_suspended(app, run).await
}

async fn wait_open(app: &Client, run: &FulfilOrderRef) -> bool {
    invariants::steps(app, run)
        .await
        .iter()
        .any(|step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst))
}

async fn signal(app: &Client, run: &FulfilOrderRef, order_id: &str, delivery: SignalDelivery) {
    let sent = app
        .signal(
            run,
            program::APPROVED.with_match_key(
                Approved {
                    approver: APPROVER.to_owned(),
                },
                order_id,
            ),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(signaled) => {
            // guarantee: W1
            // guarantee: W2
            assert_eq!(signaled.delivery, delivery, "signal to {order_id}");
        }
        other => panic!("signal to {order_id}: {other:?}"),
    }
}

async fn scenario(plan: Plan) {
    let mut scenario = Scenario::start(WORKER, "cmp01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = selection_for(plan);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(plan), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;

    let started =
        when_range_open(async || app.start(program::fulfil_batch_call(plan, batch())).await).await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of fulfil_batch: {other:?}"),
    };

    let mut orders: BTreeMap<&str, FulfilOrderRef> = BTreeMap::new();
    for order in batch().orders {
        let node = format!("order_{}", order.order_id);
        let found = wait_until(
            async || invariants::step_run_id(&app, &root, StepAddress::Node(&node)).await,
            STEP_BOUND,
            &format!("the run of node {node}"),
        )
        .await;
        let id = workflow_id(found, &node);
        let order_id = match order.order_id.as_str() {
            "o1" => "o1",
            "o2" => "o2",
            "o3" => "o3",
            other => panic!("the scenario has no order {other}"),
        };
        let _previous = orders.insert(order_id, program::fulfil_order_ref(id));
    }

    // Deterministic kill place: three pack bodies stand at the gate and every order waits in its child step.
    let ready_to_kill = async || {
        let gated = invariants::ledger_starts(&url, Some("pack")).await.len();
        if gated < GATED_BODIES_AT_KILL {
            return None;
        }
        for run in orders.values() {
            if !suspended_in_child_step(&app, run).await {
                return None;
            }
        }
        Some(())
    };
    wait_until(
        ready_to_kill,
        STEP_BOUND,
        "pack bodies at the gate and every order suspended",
    )
    .await;
    let mut killed_pids: BTreeSet<u32> = scenario
        .workers
        .get(first)
        .descendants()
        .expect("the children of the first worker");
    let _inserted = killed_pids.insert(first_pid);
    let gated_before_kill: Vec<ledger::BodyStart> = invariants::ledger_starts(&url, Some("pack"))
        .await
        .into_iter()
        .filter(|start| killed_pids.contains(&start.pid))
        .collect();
    // guarantee: G06p
    assert!(
        gated_before_kill.len() >= GATED_BODIES_AT_KILL,
        "{} pack bodies are in the killed tree, expected at least {GATED_BODIES_AT_KILL}: {gated_before_kill:?}",
        gated_before_kill.len()
    );
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    // A free seat of the first worker can start one more pack body between the read above and the kill. The read
    // after the kill holds every body that started in the killed tree.
    let started_at_kill: BTreeSet<String> = invariants::ledger_starts(&url, Some("pack"))
        .await
        .into_iter()
        .filter(|start| killed_pids.contains(&start.pid))
        .map(|start| start.key)
        .collect();

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_worker = live_worker_id(&app, scenario.workers.pid(second)).await;
    signal(&app, &orders["o2"], "o2", SignalDelivery::Buffered).await;
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("the pack gate opens");

    wait_until(
        async || wait_open(&app, &orders["o1"]).await.then_some(()),
        RECOVERY_BOUND,
        "o1 waiting for its approval",
    )
    .await;
    signal(&app, &orders["o1"], "o1", SignalDelivery::Delivered).await;
    let end = wait_for_end(&app, &root, RECOVERY_BOUND).await;

    // outcome_everywhere: the root, each order, and o3's child graph.
    let report = expected_report();
    match end {
        Ok(actual) => {
            // guarantee: RR1
            // guarantee: W8
            assert_eq!(actual, report, "fulfil_batch end")
        }
        Err(failure) => panic!("fulfil_batch end: {failure}"),
    }
    invariants::check_workflow_end(&app, &root, RunEndKind::Completed, &completed_text(&report))
        .await;
    for order_id in ["o1", "o2"] {
        let shipped = Shipment {
            order_id: order_id.to_owned(),
            approver: APPROVER.to_owned(),
        };
        invariants::check_workflow_end(
            &app,
            &orders[order_id],
            RunEndKind::Completed,
            &completed_text(&shipped),
        )
        .await;
        let node = app
            .step(
                &root,
                format!("order_{order_id}"),
                program::fulfil_order_definition(),
            )
            .await
            .expect("the order node");
        // guarantee: D01p
        // guarantee: RR4
        assert!(
            matches!(node.outcome, Some(Ok(ref actual)) if *actual == shipped),
            "{order_id}: node outcome {:?}",
            node.outcome
        );
    }
    let failed = OrderError::PackFailed {
        order_id: "o3".to_owned(),
    };
    invariants::check_workflow_end(
        &app,
        &orders["o3"],
        RunEndKind::Failed,
        &failed_text(&failed),
    )
    .await;
    let node = app
        .step(&root, "order_o3", program::fulfil_order_definition())
        .await
        .expect("the o3 node");
    // guarantee: D62p
    assert!(
        matches!(
            node.outcome,
            Some(Err(StepError::Failed(ref actual))) if *actual == failed
        ),
        "o3: node outcome {:?}",
        node.outcome
    );
    let mut pack_graphs: BTreeMap<&str, program::PackOrderRef> = BTreeMap::new();
    for order in batch().orders {
        let graph_id = invariants::step_run_id(
            &app,
            &orders[order.order_id.as_str()],
            StepAddress::Number(2),
        )
        .await
        .unwrap_or_else(|| panic!("{} made no child graph", order.order_id));
        let _previous = pack_graphs.insert(
            match order.order_id.as_str() {
                "o1" => "o1",
                "o2" => "o2",
                "o3" => "o3",
                other => panic!("the scenario has no order {other}"),
            },
            program::pack_order_ref(workflow_id(graph_id, "pack_order")),
        );
    }
    for order in batch().orders {
        if order.damaged_item.is_some() {
            continue;
        }
        let packed = Packed {
            order_id: order.order_id.clone(),
            items: order.items.clone(),
        };
        let graph = pack_graphs
            .get(order.order_id.as_str())
            .expect("the pack graph of an order");
        invariants::check_workflow_end(
            &app,
            graph,
            RunEndKind::Completed,
            &completed_text(&packed),
        )
        .await;
    }
    let o3_graph = pack_graphs.get("o3").expect("the o3 pack graph").clone();
    let o3_end = invariants::check_end_reads(
        &app,
        &o3_graph,
        RunEndKind::Failed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(&not_completed.reason, GraphRunEndReason::EndJoinNotMet(_))
            )
        },
        "pack_order(o3)",
    )
    .await;
    // guarantee: D64p
    // guarantee: G06p
    assert!(
        matches!(
            &o3_end,
            Err(WaitError::NotCompleted(not_completed))
                if matches!(&not_completed.reason, GraphRunEndReason::EndJoinNotMet(_))
        ),
        "o3 graph end: {o3_end:?}"
    );
    let (_o3_end_at, o3_event) = invariants::end_event(&app, &o3_graph).await;
    // guarantee: RR4
    assert!(
        matches!(
            o3_event.cause,
            Some(WorkflowRunEndCause::Failure(
                WorkflowFailureCause::EndJoinNotMet
            ))
        ),
        "pack_order(o3) end event: {o3_event:?}"
    );
    let pack_g = app
        .step(&o3_graph, "pack_g", program::pack_item_definition())
        .await
        .expect("the pack_g step");
    match &pack_g.outcome {
        Some(Err(StepError::Failed(ItemDamaged::ItemDamaged { item }))) => {
            // guarantee: D62p
            assert_eq!(item, "g", "pack_g outcome: {:?}", pack_g.outcome)
        }
        other => panic!("pack_g outcome: {other:?}"),
    }
    let pack_g_run = match &pack_g.facts {
        StepFacts::Ended(ended) => {
            // guarantee: D64p
            assert_eq!(ended.end, RunEndKind::Failed, "pack_g facts: {ended:?}");
            match &ended.run {
                perennial::StepRun::StepHasRun(made) => made.run_id.clone(),
                other => panic!("pack_g run: {other:?}"),
            }
        }
        other => panic!("pack_g facts: {other:?}"),
    };
    let pack_g_attempts =
        invariants::attempts(&app, &program::pack_item_ref(task_id(pack_g_run, "pack_g"))).await;
    assert_eq!(pack_g_attempts.len(), 1, "{pack_g_attempts:?}");
    match &pack_g_attempts[0] {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Failed { error, .. } => {
                assert_eq!(error.code, "ITEM_DAMAGED", "{ended:?}")
            }
            other => panic!("pack_g attempt end: {other:?}"),
        },
        other => panic!("pack_g attempt: {other:?}"),
    }
    let seal = app
        .step(&o3_graph, "seal", program::seal_box_definition())
        .await
        .expect("the seal step");
    assert!(
        matches!(seal.facts, StepFacts::Skipped(_)),
        "seal: {:?}",
        seal.facts
    );
    let price_run = invariants::step_run_id(&app, &root, StepAddress::Node("price"))
        .await
        .expect("the price step made a run");
    let price_ref = program::price_batch_ref(task_id(price_run, "price"));
    let price_attempts = invariants::attempts(&app, &price_ref).await;
    assert_eq!(price_attempts.len(), 2, "{price_attempts:?}");
    match &price_attempts[0] {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Failed { error, .. } => {
                assert_eq!(error.code, "PRICING_BUSY", "{ended:?}")
            }
            other => panic!("first price attempt end: {other:?}"),
        },
        other => panic!("first price attempt: {other:?}"),
    }
    assert!(
        matches!(
            &price_attempts[1],
            AttemptFacts::Ended(ended) if matches!(ended.end, AttemptEnd::Completed { .. })
        ),
        "{price_attempts:?}"
    );

    // effects_once, bodies_bounded, no_overlap.
    invariants::check_effects_once(&url, &expected_effects()).await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    let _previous = expected_starts.insert(body_key("price", BATCH_ID), 2);
    let _previous = expected_starts.insert(body_key("summary", BATCH_ID), 1);
    for order in batch().orders {
        let _previous = expected_starts.insert(body_key("reserve", &order.order_id), 1);
        if order.damaged_item.is_none() {
            let _previous = expected_starts.insert(body_key("seal", &order.order_id), 1);
            let _previous = expected_starts.insert(body_key("ship", &order.order_id), 1);
        }
    }
    let mut pack_task_runs: BTreeMap<String, (program::PackItemRef, bool)> = BTreeMap::new();
    for order in batch().orders {
        let graph = pack_graphs
            .get(order.order_id.as_str())
            .expect("the pack graph of an order");
        for item in &order.items {
            let node = format!("pack_{item}");
            let found = invariants::step_run_id(&app, graph, StepAddress::Node(&node))
                .await
                .unwrap_or_else(|| panic!("{node} of {} made no run", order.order_id));
            let id = task_id(found, &node);
            let key = format!("{}:{item}", order.order_id);
            let damaged = order.damaged_item.as_deref() == Some(item.as_str());
            let _previous = pack_task_runs.insert(key, (program::pack_item_ref(id), damaged));
        }
    }
    for (key, (run, damaged)) in &pack_task_runs {
        let facts = invariants::attempts(&app, run).await;
        let lost = invariants::check_lost_then_retried(
            &facts,
            &killed_worker,
            &format!("pack {key}"),
            !*damaged,
        );
        let started = started_at_kill.contains(key);
        // A claim of the killed worker whose body did not start yet is lost too, and its body starts once.
        // guarantee: G07p
        assert!(
            lost == 1 || (lost == 0 && !started),
            "pack {key}: {lost} lost attempts, body started before the kill: {started}: {facts:?}"
        );
        let _previous = expected_starts.insert(body_key("pack", key), 1 + usize::from(started));
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_tokens_grow(&url, "pack", &[]).await;

    // signals_once, crash_traceable for wake-ups, lineage, no_stuck_run.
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
            SignalDelivery::Buffered,
            invariants::SignalResolution::Consumed,
        )],
    )
    .await;
    invariants::check_signals_once(&app, &orders["o3"], &[]).await;
    invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    for run in orders.values() {
        invariants::check_lost_wake_ups_with(
            &app,
            run,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
    }
    for (order_id, run) in &orders {
        let node = app
            .step(
                &root,
                format!("order_{order_id}"),
                program::fulfil_order_definition(),
            )
            .await
            .expect("the order node");
        let expected = Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(node.facts.number()),
        };
        invariants::check_origin(&app, run, &expected).await;
    }
    // No signal is left unconsumed and no run holds an open step at the end.
    for (order_id, run) in &orders {
        for step in invariants::steps(&app, run).await {
            // guarantee: G17
            assert!(
                !matches!(step, StepFacts::Open(_)),
                "{order_id}: an open step at the end: {step}"
            );
        }
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill_isolated()
 {
    scenario(Plan::Isolated).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill_shared_async()
 {
    scenario(Plan::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill_shared_thread()
 {
    scenario(Plan::SharedThread).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cmp_01_a_graph_of_durable_orders_packing_through_child_graphs_survives_a_worker_kill_mixed()
 {
    scenario(Plan::Mixed).await;
}
