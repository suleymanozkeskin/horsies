//! Scenario OBS-01: an operations console reads one composed program through a feed reader that stops and resumes,
//! two notice handlers, every list filter, and ids that no run has.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use horsies::{
    Client, FeedPosition, FeedReadOutcome, FeedStart, PageRequest, RegisterOutcome, RunEndKind,
    RunFilter, RunSummary, SendOutcome, SignalOutcome, StepFacts, StepKind, UnregisterOutcome,
    WaitError, WorkflowRef, WorkflowRunId, WorkflowRunStateCode,
};
use horsies_e2e::harness::{Scenario, producer, wait_for_workers, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{self, EffectSet, StepAddress, completed_text};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::obs_ver_helpers::{
    assert_read_run_not_found, assert_wait_run_not_found, check_one_start_and_one_end_per_run,
    check_positions_dense, feed_event_run_text, feed_event_type_name, notice_counts, read_all,
    read_in_pages, unknown_task_run_ref, unknown_workflow_run_ref,
};
use horsies_e2e::programs::console::NOTICES_VARIABLE;
use horsies_e2e::programs::fulfilment::{
    self, Approved, Batch, BatchReport, FulfilBatchRef, FulfilOrderRef, Order, PACK_GATE,
    PackItemIn, PackOrderRef, Plan, Prices,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Build, Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const PLAN: Plan = Plan::SharedAsync;
const END_BOUND: Duration = Duration::from_secs(90);
const READER_LAG: Duration = Duration::from_secs(10 * 60);
const FEED_WAIT: Duration = Duration::from_millis(500);
const PAGE: usize = 7;
const PAGES_BEFORE_STOP: usize = 3;
const ENDED_EVENTS: [&str; 2] = ["TaskRunEndedEvent", "WorkflowRunEndedEvent"];

fn batch() -> Batch {
    Batch {
        batch_id: "b1:batch".to_owned(),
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

fn extra_order() -> Order {
    Order {
        order_id: "o4".to_owned(),
        items: vec!["x".to_owned(), "y".to_owned()],
        damaged_item: Some("y".to_owned()),
    }
}

fn expected_report(batch: &Batch) -> BatchReport {
    let shipped: Vec<String> = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_none())
        .map(|order| order.order_id.clone())
        .collect();
    let failed: Vec<(String, String)> = batch
        .orders
        .iter()
        .filter(|order| order.damaged_item.is_some())
        .map(|order| (order.order_id.clone(), fulfilment::PACK_FAILED.to_owned()))
        .collect();
    BatchReport {
        batch_id: batch.batch_id.clone(),
        shipped,
        failed,
    }
}

fn expected_effects(batch: &Batch) -> EffectSet {
    let mut effects = EffectSet::new();
    effects.insert(
        "price".to_owned(),
        [batch.batch_id.clone()].into_iter().collect(),
    );
    effects.insert(
        "reserve".to_owned(),
        batch
            .orders
            .iter()
            .map(|order| order.order_id.clone())
            .collect(),
    );
    effects.insert(
        "pack".to_owned(),
        batch
            .orders
            .iter()
            .flat_map(|order| {
                order
                    .items
                    .iter()
                    .filter(|item| order.damaged_item.as_deref() != Some(item.as_str()))
                    .map(|item| format!("{}:{item}", order.order_id))
            })
            .collect(),
    );
    effects.insert(
        "seal".to_owned(),
        batch
            .orders
            .iter()
            .filter(|order| order.damaged_item.is_none())
            .map(|order| order.order_id.clone())
            .collect(),
    );
    effects.insert(
        "ship".to_owned(),
        batch
            .orders
            .iter()
            .filter(|order| order.damaged_item.is_none())
            .map(|order| order.order_id.clone())
            .collect(),
    );
    effects.insert(
        "summary".to_owned(),
        [batch.batch_id.clone()].into_iter().collect(),
    );
    effects
}

async fn order_runs(app: &Client, root: &FulfilBatchRef) -> BTreeMap<String, FulfilOrderRef> {
    let mut found = BTreeMap::new();
    for order in batch().orders {
        let node = format!("order_{}", order.order_id);
        let read = async || invariants::step_run_id(app, root, StepAddress::Node(&node)).await;
        let run_id = wait_until(
            read,
            STEP_BOUND,
            &format!("the run of node order_{}", order.order_id),
        )
        .await;
        let workflow_id = invariants::workflow_id(run_id, &format!("order_{}", order.order_id));
        let _previous = found.insert(order.order_id, fulfilment::fulfil_order_ref(workflow_id));
    }
    found
}

async fn signal_order(app: &Client, run: &FulfilOrderRef, order_id: &str) {
    let outcome = app
        .signal(
            run,
            fulfilment::APPROVED
                .with(Approved {
                    approver: "ops:approver".to_owned(),
                })
                .match_key(order_id),
        )
        .await;
    match outcome {
        SignalOutcome::Signaled(_) => {}
        other => panic!("signal to {order_id}: {other:?}"),
    }
}

async fn wait_open(app: &Client, run: &FulfilOrderRef) -> bool {
    invariants::steps(app, run)
        .await
        .iter()
        .any(|step| matches!(step, StepFacts::Open(open) if open.kind == StepKind::WaitForFirst))
}

async fn pack_task_runs(
    app: &Client,
    orders: &BTreeMap<String, FulfilOrderRef>,
) -> BTreeMap<String, horsies_e2e::programs::fulfilment::PackItemRef> {
    let mut runs = BTreeMap::new();
    for order in batch().orders {
        let order_run = orders
            .get(&order.order_id)
            .unwrap_or_else(|| panic!("missing order run {}", order.order_id));
        let graph_id = invariants::step_run_id(app, order_run, StepAddress::Number(2))
            .await
            .unwrap_or_else(|| panic!("{} made no child graph", order.order_id));
        let graph = fulfilment::pack_order_ref(invariants::workflow_id(
            graph_id,
            &format!("child graph of {}", order.order_id),
        ));
        for item in &order.items {
            let node = format!("pack_{item}");
            let task_id = invariants::step_run_id(app, &graph, StepAddress::Node(&node))
                .await
                .unwrap_or_else(|| panic!("pack_{item} of {} made no run", order.order_id));
            let task = fulfilment::pack_item_ref(invariants::task_id(
                task_id,
                &format!("pack_{item} of {}", order.order_id),
            ));
            let _previous = runs.insert(format!("{}:{item}", order.order_id), task);
        }
    }
    runs
}

async fn listed(app: &Client, filter: RunFilter, page_size: u32) -> Vec<RunSummary> {
    let mut rows = Vec::new();
    let mut after = None;
    for _ in 0..invariants::PAGE_BOUND {
        let page = match after.clone() {
            None => PageRequest::first(page_size),
            Some(cursor) => PageRequest::after(cursor, page_size),
        };
        let found = match app.ops().list_runs(filter.clone(), page).await {
            Ok(found) => found,
            Err(reason) => panic!("list runs: {reason}"),
        };
        rows.extend(found.items);
        after = found.next_page;
        if after.is_none() {
            return rows;
        }
    }
    panic!("more pages than the bound");
}

fn workflow_row_ids(rows: &[RunSummary]) -> Vec<WorkflowRunId> {
    rows.iter()
        .map(|row| match row {
            RunSummary::Workflow(row) => row.run.clone(),
            RunSummary::Task(row) => panic!("expected a workflow row, got task {}", row.name),
        })
        .collect()
}

fn task_row_ids(rows: &[RunSummary]) -> Vec<horsies::TaskRunId> {
    rows.iter()
        .map(|row| match row {
            RunSummary::Task(row) => row.run.clone(),
            RunSummary::Workflow(row) => panic!("expected a task row, got workflow {}", row.name),
        })
        .collect()
}

fn workflow_id_set(rows: &[RunSummary]) -> HashSet<WorkflowRunId> {
    workflow_row_ids(rows).into_iter().collect()
}

fn ids_of_workflow_refs<W: WorkflowRef>(
    runs: impl IntoIterator<Item = W>,
) -> HashSet<WorkflowRunId> {
    runs.into_iter().map(|run| run.id().clone()).collect()
}

async fn scenario(_mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "obs01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let notices = std::env::temp_dir().join(format!(
        "horsies-e2e-obs01-notices-{}-{}.txt",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::write(&notices, "").expect("create the notices file");
    let notices_text = notices.to_string_lossy().into_owned();
    let selection = Selection {
        program: Program::Console,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let _worker = scenario
        .workers
        .start(
            selection,
            "w1",
            &[(NOTICES_VARIABLE, notices_text.as_str())],
        )
        .expect("the console worker starts");
    let app = producer(fulfilment::definitions(PLAN), &url).expect("the producer");
    wait_for_workers(&app, 1).await;

    let mut starts: BTreeMap<String, FeedPosition> = BTreeMap::new();
    for name in ["paged", "whole"] {
        match app.feed().register(name, FeedStart::Now, READER_LAG).await {
            RegisterOutcome::ReaderRegistered { position } => {
                let _previous = starts.insert(name.to_owned(), position);
            }
            other => panic!("register reader {name}: {other:?}"),
        }
    }

    let batch_input = batch();
    let started = when_range_open(async || {
        app.start(fulfilment::fulfil_batch_call(PLAN, batch_input.clone()))
            .await
    })
    .await;
    let root = match started {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("start of the batch: {other:?}"),
    };
    let orders = order_runs(&app, &root).await;
    signal_order(&app, orders.get("o2").expect("o2"), "o2").await;
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("open the pack gate");
    let o1 = orders.get("o1").expect("o1").clone();
    wait_until(
        async || wait_open(&app, &o1).await.then_some(()),
        END_BOUND,
        "o1 waiting for its approval",
    )
    .await;
    signal_order(&app, &o1, "o1").await;
    let end = wait_for_end(&app, &root, END_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the batch did not complete: {failure:?}"));
    let expected = expected_report(&batch());
    // guarantee: O1
    assert_eq!(end, expected, "the batch report");
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;
    let packs = pack_task_runs(&app, &orders).await;

    // The feed: a paged reader that stops after a saved position and resumes from the saved text reads the same
    // events at the same positions as a reader that reads the whole feed at once.
    let whole = read_all(
        &app,
        "whole",
        starts.get("whole").expect("whole start"),
        FEED_WAIT,
    )
    .await;
    let paged = read_in_pages(
        &app,
        "paged",
        starts.get("paged").expect("paged start"),
        FEED_WAIT,
        PAGE,
        PAGES_BEFORE_STOP,
    )
    .await;
    // guarantee: O2
    assert_eq!(
        paged.len(),
        whole.len(),
        "the paged reader differs from the whole read"
    );
    for (paged_event, whole_event) in paged.iter().zip(&whole) {
        // guarantee: O3
        assert_eq!(
            paged_event.position.to_string(),
            whole_event.position.to_string(),
            "the position of a paged event differs from the whole read"
        );
        // guarantee: E11p
        assert_eq!(
            format!("{:?}", paged_event.event),
            format!("{:?}", whole_event.event),
            "the event of a paged reader differs from the whole read"
        );
    }
    check_positions_dense(&whole);
    let runs_in_feed = check_one_start_and_one_end_per_run(&whole);
    // guarantee: E13
    assert_eq!(
        runs_in_feed.len(),
        7 + 17,
        "{} runs in the feed",
        runs_in_feed.len()
    );
    for item in &whole {
        let text = format!("{:?}", item.event);
        // guarantee: E01p
        assert!(
            !text.contains("b1:batch") && !text.contains("ops:approver"),
            "an event carries a payload: {text}"
        );
    }

    // Notices: the handler that fails did not stop the handler that records, and the worker went on. Each run that
    // the worker ended has its ended event in the notices, and no notice is an event that the feed lacks.
    let mut feed_events: BTreeMap<(String, String), usize> = BTreeMap::new();
    for item in &whole {
        if let Some(run) = feed_event_run_text(&item.event) {
            *feed_events
                .entry((feed_event_type_name(&item.event).to_owned(), run))
                .or_insert(0) += 1;
        }
    }
    let ended_in_feed: BTreeSet<(String, String)> = feed_events
        .keys()
        .filter(|(kind, _)| ENDED_EVENTS.contains(&kind.as_str()))
        .cloned()
        .collect();
    wait_until(
        async || {
            let noticed = notice_counts(&notices);
            let ended_noticed: BTreeSet<(String, String)> = noticed
                .keys()
                .filter(|(kind, _)| ENDED_EVENTS.contains(&kind.as_str()))
                .cloned()
                .collect();
            (ended_noticed == ended_in_feed).then_some(())
        },
        END_BOUND,
        "the ended events of every run in the notices",
    )
    .await;
    let noticed = notice_counts(&notices);
    for ((kind, run), count) in &noticed {
        let feed_count = feed_events
            .get(&(kind.clone(), run.clone()))
            .copied()
            .unwrap_or(0);
        // guarantee: E10
        assert!(
            *count <= feed_count,
            "notices that the feed does not hold: {kind} {run} ({count} > {feed_count})"
        );
    }

    // Two more runs that the caller makes: a task that fails with its declared error, and an order that fails
    // PACK_FAILED. Both are top-level runs; the failed runs of the batch are children and steps.
    let sent = app
        .send(fulfilment::pack_item_call(
            PLAN,
            PackItemIn {
                order_id: "t1".to_owned(),
                item: "z".to_owned(),
                damaged: true,
            },
        ))
        .await;
    let top_task = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send pack_item: {other:?}"),
    };
    let top_order_started = when_range_open(async || {
        app.start(fulfilment::fulfil_order_call(
            PLAN,
            fulfilment::order_input(
                extra_order(),
                Prices {
                    batch_id: "b1:batch".to_owned(),
                    unit_cents: 100,
                },
            ),
        ))
        .await
    })
    .await;
    let top_order = match top_order_started {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("start top order: {other:?}"),
    };
    match app.wait(&top_task, END_BOUND).await {
        Err(WaitError::Failed(error)) => assert_eq!(
            error,
            fulfilment::ItemDamaged::ItemDamaged {
                item: "z".to_owned()
            }
        ),
        other => panic!("the top task ended with {other:?}"),
    }
    match app.wait(&top_order, END_BOUND).await {
        Err(WaitError::Failed(error)) => assert_eq!(
            error,
            fulfilment::OrderError::PackFailed {
                order_id: "o4".to_owned()
            }
        ),
        other => panic!("the top order ended with {other:?}"),
    }
    let top_graph_id = invariants::step_run_id(&app, &top_order, StepAddress::Number(2))
        .await
        .expect("top order made no child graph");
    let top_graph = fulfilment::pack_order_ref(invariants::workflow_id(
        top_graph_id,
        "the top order's child graph",
    ));

    // list_runs: every filter, from the scenario's own runs.
    let mut pack_graphs: BTreeMap<String, PackOrderRef> = BTreeMap::new();
    for (order_id, order_run) in &orders {
        let graph_id = invariants::step_run_id(&app, order_run, StepAddress::Number(2))
            .await
            .unwrap_or_else(|| panic!("order {order_id} made no child graph"));
        let graph = fulfilment::pack_order_ref(invariants::workflow_id(
            graph_id,
            &format!("child graph of {order_id}"),
        ));
        let _previous = pack_graphs.insert(order_id.clone(), graph);
    }
    let mut workflow_ids: HashSet<WorkflowRunId> = HashSet::new();
    let _ = workflow_ids.insert(root.id().clone());
    workflow_ids.extend(orders.values().map(|run| run.id().clone()));
    workflow_ids.extend(pack_graphs.values().map(|run| run.id().clone()));
    let _ = workflow_ids.insert(top_order.id().clone());
    let _ = workflow_ids.insert(top_graph.id().clone());
    let damaged = packs.get("o3:g").expect("damaged pack o3:g").clone();

    let every = listed(&app, RunFilter::workflow_runs(), 2).await;
    assert_eq!(every.len(), workflow_ids.len(), "{every:?}");
    assert_eq!(workflow_id_set(&every), workflow_ids);

    let completed: HashSet<WorkflowRunId> = [
        root.id().clone(),
        orders["o1"].id().clone(),
        orders["o2"].id().clone(),
        pack_graphs["o1"].id().clone(),
        pack_graphs["o2"].id().clone(),
    ]
    .into_iter()
    .collect();
    let failed: HashSet<WorkflowRunId> = [
        orders["o3"].id().clone(),
        pack_graphs["o3"].id().clone(),
        top_order.id().clone(),
        top_graph.id().clone(),
    ]
    .into_iter()
    .collect();
    for (kind, expected_ids) in [
        (RunEndKind::Completed, completed),
        (RunEndKind::Failed, failed),
        (RunEndKind::Cancelled, HashSet::new()),
    ] {
        let rows = listed(
            &app,
            RunFilter::workflow_runs().end(kind),
            invariants::PAGE_SIZE,
        )
        .await;
        assert_eq!(workflow_id_set(&rows), expected_ids, "{kind:?}: {rows:?}");
    }
    for state in [
        WorkflowRunStateCode::Active,
        WorkflowRunStateCode::Paused,
        WorkflowRunStateCode::Quarantined,
    ] {
        let rows = listed(
            &app,
            RunFilter::workflow_runs().workflow_state(state),
            invariants::PAGE_SIZE,
        )
        .await;
        assert!(rows.is_empty(), "{state:?}: {rows:?}");
    }
    for (filter, expected_ids) in [
        (
            RunFilter::workflow_runs().definition(fulfilment::fulfil_order_definition()),
            ids_of_workflow_refs(orders.values().cloned())
                .into_iter()
                .chain(std::iter::once(top_order.id().clone()))
                .collect::<HashSet<_>>(),
        ),
        (
            RunFilter::workflow_runs().definition(fulfilment::pack_order_definition()),
            ids_of_workflow_refs(pack_graphs.values().cloned())
                .into_iter()
                .chain(std::iter::once(top_graph.id().clone()))
                .collect::<HashSet<_>>(),
        ),
        (
            RunFilter::workflow_runs().definition(fulfilment::fulfil_batch_definition()),
            [root.id().clone()].into_iter().collect(),
        ),
    ] {
        let rows = listed(&app, filter, invariants::PAGE_SIZE).await;
        assert_eq!(workflow_id_set(&rows), expected_ids, "{rows:?}");
    }
    // The not-completed lists hold the runs that an operator can rerun: top-level runs. A failed child run and a failed
    // step task are not in them, and they are in the lists by end.
    assert_eq!(
        workflow_id_set(
            &listed(
                &app,
                RunFilter::not_completed_workflow_runs(),
                invariants::PAGE_SIZE
            )
            .await
        ),
        [top_order.id().clone()].into_iter().collect::<HashSet<_>>()
    );
    assert_eq!(
        task_row_ids(
            &listed(
                &app,
                RunFilter::not_completed_task_runs(),
                invariants::PAGE_SIZE
            )
            .await
        )
        .into_iter()
        .collect::<HashSet<_>>(),
        [top_task.id().clone()].into_iter().collect::<HashSet<_>>()
    );
    assert_eq!(
        task_row_ids(
            &listed(
                &app,
                RunFilter::not_completed_task_runs().definition(fulfilment::pack_item_definition()),
                invariants::PAGE_SIZE,
            )
            .await
        )
        .into_iter()
        .collect::<HashSet<_>>(),
        [top_task.id().clone()].into_iter().collect::<HashSet<_>>()
    );
    assert!(
        listed(
            &app,
            RunFilter::not_completed_task_runs().name("cmp01_seal_box"),
            invariants::PAGE_SIZE,
        )
        .await
        .is_empty()
    );
    assert!(
        !task_row_ids(
            &listed(
                &app,
                RunFilter::not_completed_task_runs(),
                invariants::PAGE_SIZE
            )
            .await
        )
        .iter()
        .any(|id| id == damaged.id())
    );
    assert_eq!(
        task_row_ids(&listed(&app, RunFilter::task_runs(), invariants::PAGE_SIZE).await)
            .into_iter()
            .collect::<HashSet<_>>(),
        [top_task.id().clone()].into_iter().collect::<HashSet<_>>()
    );
    assert!(
        listed(&app, RunFilter::live_task_runs(), invariants::PAGE_SIZE)
            .await
            .is_empty()
    );
    assert!(
        listed(&app, RunFilter::quarantined(), invariants::PAGE_SIZE)
            .await
            .is_empty()
    );
    assert_eq!(
        workflow_id_set(&listed(&app, RunFilter::children_of(&root), invariants::PAGE_SIZE).await),
        ids_of_workflow_refs(orders.values().cloned())
    );
    assert_eq!(
        workflow_id_set(
            &listed(
                &app,
                RunFilter::children_of(&orders["o1"]),
                invariants::PAGE_SIZE
            )
            .await
        ),
        [pack_graphs["o1"].id().clone()]
            .into_iter()
            .collect::<HashSet<_>>()
    );
    assert!(
        listed(
            &app,
            RunFilter::children_of(&pack_graphs["o1"]),
            invariants::PAGE_SIZE
        )
        .await
        .is_empty()
    );
    let steps_of_root = listed(&app, RunFilter::steps_of(&root), invariants::PAGE_SIZE).await;
    assert_eq!(
        steps_of_root
            .iter()
            .map(RunSummary::name)
            .collect::<Vec<_>>(),
        vec!["cmp01_price_batch", "cmp01_summarize"],
        "{steps_of_root:?}"
    );
    let steps_of_o3_graph = listed(
        &app,
        RunFilter::steps_of(&pack_graphs["o3"]),
        invariants::PAGE_SIZE,
    )
    .await;
    let expected_o3_steps: HashSet<horsies::TaskRunId> = ['f', 'g', 'h']
        .iter()
        .map(|item| packs[&format!("o3:{item}")].id().clone())
        .collect();
    assert_eq!(
        task_row_ids(&steps_of_o3_graph)
            .into_iter()
            .collect::<HashSet<_>>(),
        expected_o3_steps,
        "{steps_of_o3_graph:?}"
    );
    let steps_of_o1 = listed(
        &app,
        RunFilter::steps_of(&orders["o1"]),
        invariants::PAGE_SIZE,
    )
    .await;
    assert_eq!(
        steps_of_o1.iter().map(RunSummary::name).collect::<Vec<_>>(),
        vec!["cmp01_reserve_stock", "cmp01_ship_order"],
        "{steps_of_o1:?}"
    );
    assert!(
        listed(&app, RunFilter::reruns_of(&root), invariants::PAGE_SIZE)
            .await
            .is_empty()
    );

    // Ids that no run has: every read answers RunNotFound, never a retry.
    let absent_graph = unknown_workflow_run_ref();
    let absent_task = unknown_task_run_ref(Utc::now() - ChronoDuration::days(2));
    assert_read_run_not_found(app.state(&absent_graph).await, "graph state");
    assert_read_run_not_found(
        app.steps(&absent_graph, PageRequest::first(3)).await,
        "graph steps",
    );
    assert_read_run_not_found(
        app.step(
            &absent_graph,
            "first".to_owned(),
            fulfilment::price_batch_definition(),
        )
        .await,
        "graph step",
    );
    assert_read_run_not_found(
        app.history(&absent_graph, PageRequest::first(3)).await,
        "graph history",
    );
    assert_read_run_not_found(app.input(&absent_graph).await, "graph input");
    assert_wait_run_not_found(
        app.wait(&absent_graph, Duration::from_secs(1)).await,
        "graph wait",
    );
    assert_read_run_not_found(
        app.workflow_run(absent_graph.id()).await,
        "workflow run of id",
    );
    assert_read_run_not_found(app.state(&absent_task).await, "task state");
    assert_read_run_not_found(app.attempts(&absent_task).await, "task attempts");
    assert_read_run_not_found(app.input(&absent_task).await, "task input");
    assert_wait_run_not_found(
        app.wait(&absent_task, Duration::from_secs(1)).await,
        "task wait",
    );

    // The readers go away: the first removal removes, the second finds none, and a read of a removed reader is refused.
    for name in ["paged", "whole"] {
        let removed = app.feed().unregister(name).await;
        assert!(
            matches!(&removed, UnregisterOutcome::ReaderRemoved),
            "{name}: {removed:?}"
        );
        let again = app.feed().unregister(name).await;
        assert!(
            matches!(&again, UnregisterOutcome::ReaderAlreadyAbsent),
            "{name}: {again:?}"
        );
        let gone = app
            .feed()
            .read(name, starts.get(name).expect("reader start"), FEED_WAIT)
            .await;
        match gone {
            FeedReadOutcome::NotRead(reason) => {
                assert!(
                    matches!(&reason, horsies::FeedReadReason::FeedReaderNotRegistered(_)),
                    "{name}: {reason:?}"
                );
            }
            other => panic!("{name}: {other:?}"),
        }
    }

    // outcome_everywhere (the program) and the effects of the program, once each.
    let mut effects = expected_effects(&batch());
    let _ = effects
        .entry("reserve".to_owned())
        .or_default()
        .insert("o4".to_owned());
    let _ = effects
        .entry("pack".to_owned())
        .or_default()
        .insert("o4:x".to_owned());
    invariants::check_effects_once(&url, &effects).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    let _removed_file = std::fs::remove_file(&notices);
}

scenario_per_mode!(scenario, [SharedAsync => obs_01_shared_async]);
