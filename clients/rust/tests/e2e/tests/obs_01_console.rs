//! Scenario OBS-01: an operations console reads one composed program through a feed reader that stops and resumes,
//! two notice handlers, every list filter, and ids that no run has.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use perennial::{
    Client, EventAtPosition, FeedEvent, FeedPosition, FeedReadOutcome, FeedRegisterOutcome,
    FeedStart, FeedUnregisterOutcome, PageRequest, RunEndKind, RunFilter, RunSummary, SendOutcome,
    SignalOutcome, StepFacts, StepKind, StepRun, StepStateCode, TaskRunEvent, TaskRunId, Timestamp,
    VersionMoveOutcome, WaitAnswer, WaitError, WorkflowRef, WorkflowRunEvent, WorkflowRunId,
};
use perennial_e2e::flt_helpers::start_run;
use perennial_e2e::harness::{
    Scenario, live_worker_id, producer, wait_for_workers, wait_until, when_range_open,
};
use perennial_e2e::helpers::{wait_body_keys, wait_for_end};
use perennial_e2e::invariants::{self, EffectSet, StepAddress, completed_text};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::obs_ver_helpers::{
    assert_read_run_not_found, assert_wait_run_not_found, check_one_start_and_one_end_per_run,
    check_positions_dense, feed_event_run_text, feed_event_type_name, feed_since, notice_counts,
    read_all, read_in_pages, unknown_task_run_ref, unknown_workflow_run_ref, wait_suspended_in,
    watch_feed,
};
use perennial_e2e::programs::console::NOTICES_VARIABLE;
use perennial_e2e::programs::fulfilment::{
    self, Approved, Batch, BatchReport, FulfilBatchRef, FulfilOrderRef, Order, PACK_GATE, PackIn,
    PackItemIn, PackOrderRef, Plan, Prices,
};
use perennial_e2e::programs::version_refusal::{self, MOVE_GO, MoveGo, MoveIn};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Build, Mode, Program, Selection};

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
            fulfilment::APPROVED.with_match_key(
                Approved {
                    approver: "ops:approver".to_owned(),
                },
                order_id,
            ),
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
) -> BTreeMap<String, perennial_e2e::programs::fulfilment::PackItemRef> {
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

async fn listed(app: &Client, filter: impl Into<RunFilter>, page_size: u32) -> Vec<RunSummary> {
    let filter = filter.into();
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
            RunSummary::Workflow(row) => row.run_id.clone(),
            RunSummary::Task(row) => panic!("expected a workflow row, got task {}", row.name),
        })
        .collect()
}

fn task_row_ids(rows: &[RunSummary]) -> Vec<perennial::TaskRunId> {
    rows.iter()
        .map(|row| match row {
            RunSummary::Task(row) => row.run_id.clone(),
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

/// The ends of the steps of one run, as the feed has them and as `app.steps` has them.
struct StepEnds {
    /// The numbers of the steps with a step event of an end.
    recorded: BTreeSet<u32>,
    /// The numbers of the ended steps that made no task run: each has its step event.
    other_steps: BTreeSet<u32>,
    /// The task runs of the ended task steps that made one: the end of such a step is the end of its run.
    task_runs: Vec<TaskRunId>,
}

async fn step_ends<W: WorkflowRef>(
    app: &Client,
    run: &W,
    events: &[EventAtPosition<FeedEvent>],
) -> StepEnds {
    let recorded = events
        .iter()
        .filter_map(|item| match &item.event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
                run_id: of,
                step,
                state,
                ..
            }) if of == run.id() && invariants::is_graph_step_end(*state) => Some(*step),
            _ => None,
        })
        .collect();
    let mut other_steps = BTreeSet::new();
    let mut task_runs = Vec::new();
    for step in invariants::steps(app, run).await {
        match &step {
            StepFacts::Open(_) => {}
            StepFacts::Ended(ended) if ended.kind == StepKind::Task => match &ended.run {
                StepRun::StepHasRun(made) => {
                    task_runs.push(invariants::task_id(made.run_id.clone(), "a task step"));
                }
                StepRun::StepHasNoRun => {
                    let _ = other_steps.insert(step.number());
                }
            },
            StepFacts::Ended(_) | StepFacts::Skipped(_) | StepFacts::KeptRunning(_) => {
                let _ = other_steps.insert(step.number());
            }
        }
    }
    StepEnds {
        recorded,
        other_steps,
        task_runs,
    }
}

/// Each event carries the database time at which it happened: inside the two clock reads around the program, and no run
/// ends before it starts.
fn check_event_times(
    events: &[EventAtPosition<FeedEvent>],
    earliest: Timestamp,
    latest: Timestamp,
) {
    let mut started: BTreeMap<String, Timestamp> = BTreeMap::new();
    for item in events {
        // guarantee: O1
        assert!(
            earliest <= item.at && item.at <= latest,
            "{:?} at {}, outside {earliest} to {latest}",
            item.event,
            item.at
        );
        let run = feed_event_run_text(&item.event);
        match (&item.event, run) {
            (
                FeedEvent::TaskRun(TaskRunEvent::Sent { .. })
                | FeedEvent::WorkflowRun(WorkflowRunEvent::Started { .. }),
                Some(run),
            ) => {
                let _previous = started.insert(run, item.at);
            }
            (
                FeedEvent::TaskRun(TaskRunEvent::Ended { .. })
                | FeedEvent::WorkflowRun(WorkflowRunEvent::Ended { .. }),
                Some(run),
            ) => {
                let began = started
                    .get(&run)
                    .unwrap_or_else(|| panic!("{run} ended with no start in the feed"));
                // guarantee: O1
                assert!(
                    *began <= item.at,
                    "{run} ended at {}, before its start at {began}",
                    item.at
                );
            }
            _ => {}
        }
    }
}

/// The counts of the runs of the events that `pick` gives a run for.
fn runs_of_events(
    events: &[EventAtPosition<FeedEvent>],
    pick: impl Fn(&WorkflowRunEvent) -> Option<&WorkflowRunId>,
) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for item in events {
        if let FeedEvent::WorkflowRun(event) = &item.event
            && let Some(run) = pick(event)
        {
            *counts.entry(run.to_string()).or_insert(0) += 1;
        }
    }
    counts
}

async fn scenario(_mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "obs01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let notices = std::env::temp_dir().join(format!(
        "perennial-e2e-obs01-notices-{}-{}.txt",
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
            FeedRegisterOutcome::ReaderRegistered { position } => {
                let _previous = starts.insert(name.to_owned(), position);
            }
            other => panic!("register reader {name}: {other:?}"),
        }
    }

    let before_start = database_time(&app).await;
    let batch_input = batch();
    let started = when_range_open(async || {
        app.start(fulfilment::fulfil_batch_call(PLAN, batch_input.clone()))
            .await
    })
    .await;
    let root = match started {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start of the batch: {other:?}"),
    };
    let orders = order_runs(&app, &root).await;
    signal_order(&app, orders.get("o2").expect("o2"), "o2").await;
    // Every pack body stands at the gate, so each pack task run that started is live until the gate opens.
    wait_body_keys(&url, "pack", &["o2:d", "o2:e"], 1).await;
    let mut live_packs: Vec<Vec<TaskRunId>> = Vec::new();
    for filter in [
        RunFilter::open_task_runs().states(&[
            perennial::TaskRunOpenCode::Claimed,
            perennial::TaskRunOpenCode::Running,
            perennial::TaskRunOpenCode::Cancelling,
        ]),
        RunFilter::open_task_runs()
            .states(&[
                perennial::TaskRunOpenCode::Claimed,
                perennial::TaskRunOpenCode::Running,
                perennial::TaskRunOpenCode::Cancelling,
            ])
            .definition(fulfilment::pack_item_definition()),
    ] {
        live_packs.push(task_row_ids(
            &listed(&app, filter, invariants::PAGE_SIZE).await,
        ));
    }
    let other = listed(
        &app,
        RunFilter::open_task_runs()
            .states(&[
                perennial::TaskRunOpenCode::Claimed,
                perennial::TaskRunOpenCode::Running,
                perennial::TaskRunOpenCode::Cancelling,
            ])
            .name("cmp01_seal_box"),
        invariants::PAGE_SIZE,
    )
    .await;
    // guarantee: E01p
    assert!(other.is_empty(), "live task run list: {other:?}");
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
    let after_end = database_time(&app).await;
    let pack_ids: HashSet<TaskRunId> = packs.values().map(|run| run.id().clone()).collect();
    for live in &live_packs {
        // guarantee: E01p
        assert!(
            [packs["o2:d"].id(), packs["o2:e"].id()]
                .iter()
                .all(|id| live.contains(id))
                && live.iter().all(|id| pack_ids.contains(id)),
            "live task run list: {live:?}"
        );
    }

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
    check_event_times(&whole, before_start, after_end);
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

    let price_run = invariants::step_run_id(&app, &root, StepAddress::Node("price"))
        .await
        .expect("the price node made no run");
    let price_run = invariants::task_id(price_run, "price");
    let superseded: Vec<(TaskRunId, u32)> = whole
        .iter()
        .filter_map(|item| match &item.event {
            FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded {
                run_id: run,
                attempt,
                ..
            }) => Some((run.clone(), *attempt)),
            _ => None,
        })
        .collect();
    // The price body fails its first attempt by construction and succeeds on the second.
    // guarantee: E11p
    assert_eq!(superseded, vec![(price_run, 1)], "feed superseded attempts");
    let approved: BTreeMap<String, usize> = [&orders["o1"], &orders["o2"]]
        .iter()
        .map(|run| (run.id().to_string(), 1))
        .collect();
    let accepted = runs_of_events(&whole, |event| match event {
        WorkflowRunEvent::SignalAccepted { run_id: run, .. } => Some(run),
        _ => None,
    });
    let consumed = runs_of_events(&whole, |event| match event {
        WorkflowRunEvent::SignalConsumed { run_id: run, .. } => Some(run),
        _ => None,
    });
    let not_consumed = runs_of_events(&whole, |event| match event {
        WorkflowRunEvent::SignalNotConsumedAtEnd { run_id: run, .. } => Some(run),
        _ => None,
    });
    // The test sends one approval to o1 and one to o2, and none to o3.
    // guarantee: E11p
    assert_eq!(accepted, approved, "feed accepted signals");
    // guarantee: E11p
    assert_eq!(consumed, approved, "feed consumed signals");
    assert!(not_consumed.is_empty(), "{not_consumed:?}");
    let rows = ledger::connect(&url)
        .await
        .expect("a connection to the scenario database")
        .query(
            "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups GROUP BY workflow_run_id",
            &[],
        )
        .await
        .expect("the wake-up records");
    let mut wake_up_rows: Vec<usize> = rows
        .iter()
        .map(|row| usize::try_from(row.get::<_, i64>(0)).expect("a count"))
        .collect();
    wake_up_rows.sort_unstable();
    let mut wake_up_events: Vec<usize> = runs_of_events(&whole, |event| match event {
        WorkflowRunEvent::WakeUpEnded { run_id: run, .. } => Some(run),
        _ => None,
    })
    .into_values()
    .collect();
    wake_up_events.sort_unstable();
    // The wake-up table is not the feed: each wake-up of each run has its event.
    // guarantee: E11p
    assert_eq!(wake_up_events, wake_up_rows, "feed ended wake-ups");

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
    let between_the_groups = database_time(&app).await;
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
        perennial::StartOutcome::Started(started) => started.run,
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

    let mut ends = vec![step_ends(&app, &root, &whole).await];
    for run in orders.values() {
        ends.push(step_ends(&app, run, &whole).await);
    }
    for order_id in orders.keys() {
        ends.push(step_ends(&app, &pack_graphs[order_id], &whole).await);
    }
    let ended_task_runs: Vec<TaskRunId> = whole
        .iter()
        .filter_map(|item| match &item.event {
            FeedEvent::TaskRun(TaskRunEvent::Ended { run_id: run, .. }) => Some(run.clone()),
            _ => None,
        })
        .collect();
    for end in &ends {
        // guarantee: E11p
        assert!(
            end.task_runs
                .iter()
                .all(|run| ended_task_runs.contains(run)),
            "feed task run ends: {:?}",
            end.task_runs
        );
        // guarantee: E11p
        assert_eq!(end.recorded, end.other_steps, "feed recorded steps");
    }

    let every = listed(
        &app,
        RunFilter::ended_workflow_runs(perennial::ChildRuns::Included),
        2,
    )
    .await;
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
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included).ends(&[kind]),
            invariants::PAGE_SIZE,
        )
        .await;
        assert_eq!(workflow_id_set(&rows), expected_ids, "{kind:?}: {rows:?}");
    }
    let open = listed(&app, RunFilter::open_workflow_runs(), invariants::PAGE_SIZE).await;
    assert!(open.is_empty(), "{open:?}");
    for (filter, expected_ids) in [
        (
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                .definition(fulfilment::fulfil_order_definition()),
            ids_of_workflow_refs(orders.values().cloned())
                .into_iter()
                .chain(std::iter::once(top_order.id().clone()))
                .collect::<HashSet<_>>(),
        ),
        (
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                .definition(fulfilment::pack_order_definition()),
            ids_of_workflow_refs(pack_graphs.values().cloned())
                .into_iter()
                .chain(std::iter::once(top_graph.id().clone()))
                .collect::<HashSet<_>>(),
        ),
        (
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                .definition(fulfilment::fulfil_batch_definition()),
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
                RunFilter::ended_workflow_runs(perennial::ChildRuns::LeftOut)
                    .ends(perennial::NOT_COMPLETED_ENDS),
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
                RunFilter::ended_task_runs().ends(perennial::NOT_COMPLETED_ENDS),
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
                RunFilter::ended_task_runs()
                    .ends(perennial::NOT_COMPLETED_ENDS)
                    .definition(fulfilment::pack_item_definition()),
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
            RunFilter::ended_task_runs()
                .ends(perennial::NOT_COMPLETED_ENDS)
                .name("cmp01_seal_box"),
            invariants::PAGE_SIZE,
        )
        .await
        .is_empty()
    );
    assert!(
        !task_row_ids(
            &listed(
                &app,
                RunFilter::ended_task_runs().ends(perennial::NOT_COMPLETED_ENDS),
                invariants::PAGE_SIZE
            )
            .await
        )
        .iter()
        .any(|id| id == damaged.id())
    );
    assert_eq!(
        task_row_ids(
            &listed(
                &app,
                RunFilter::ended_task_runs().ends(perennial::NOT_COMPLETED_ENDS),
                invariants::PAGE_SIZE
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
            RunFilter::open_task_runs().states(&[
                perennial::TaskRunOpenCode::Claimed,
                perennial::TaskRunOpenCode::Running,
                perennial::TaskRunOpenCode::Cancelling
            ]),
            invariants::PAGE_SIZE
        )
        .await
        .is_empty()
    );
    assert!(
        listed(
            &app,
            RunFilter::quarantined_workflow_runs(),
            invariants::PAGE_SIZE
        )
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
    let expected_o3_steps: HashSet<perennial::TaskRunId> = ['f', 'g', 'h']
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

    // `before` cuts at a database time between the batch and the two runs that the caller made after it.
    let older = workflow_id_set(
        &listed(
            &app,
            RunFilter::ended_workflow_runs(perennial::ChildRuns::Included)
                .before(between_the_groups),
            invariants::PAGE_SIZE,
        )
        .await,
    );
    let mut batch_ids = workflow_ids.clone();
    let _ = batch_ids.remove(top_order.id());
    let _ = batch_ids.remove(top_graph.id());
    // guarantee: E01p
    assert_eq!(older, batch_ids, "run list before a time");
    let older_failed = listed(
        &app,
        RunFilter::ended_task_runs()
            .ends(perennial::NOT_COMPLETED_ENDS)
            .before(between_the_groups),
        invariants::PAGE_SIZE,
    )
    .await;
    // guarantee: E01p
    assert!(
        older_failed.is_empty(),
        "run list before a time: {older_failed:?}"
    );
    let later = database_time(&app).await;
    let all_workflows = listed(
        &app,
        RunFilter::ended_workflow_runs(perennial::ChildRuns::Included).before(later),
        invariants::PAGE_SIZE,
    )
    .await;
    // guarantee: E01p
    assert_eq!(
        workflow_id_set(&all_workflows),
        workflow_ids,
        "run list before a time"
    );
    let all_failed = listed(
        &app,
        RunFilter::ended_task_runs()
            .ends(perennial::NOT_COMPLETED_ENDS)
            .before(later),
        invariants::PAGE_SIZE,
    )
    .await;
    // guarantee: E01p
    assert_eq!(
        task_row_ids(&all_failed),
        vec![top_task.id().clone()],
        "run list before a time"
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
            matches!(&removed, FeedUnregisterOutcome::ReaderRemoved),
            "{name}: {removed:?}"
        );
        let again = app.feed().unregister(name).await;
        assert!(
            matches!(&again, FeedUnregisterOutcome::ReaderAlreadyAbsent),
            "{name}: {again:?}"
        );
        let gone = app
            .feed()
            .acknowledge_and_read(name, starts.get(name).expect("reader start"), FEED_WAIT)
            .await;
        match gone {
            FeedReadOutcome::NotRead(reason) => {
                assert!(
                    matches!(
                        &reason,
                        perennial::sets::FeedReadReason::FeedReaderNotRegistered(_)
                    ),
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

/// The task runs of the sent events, in feed order.
fn sent_runs(events: &[EventAtPosition<FeedEvent>]) -> Vec<TaskRunId> {
    events
        .iter()
        .filter_map(|item| match &item.event {
            FeedEvent::TaskRun(TaskRunEvent::Sent { run_id: run, .. }) => Some(run.clone()),
            _ => None,
        })
        .collect()
}

/// Read window by window after `after` until a window holds the sent event of `run`. Gives the events up to that event,
/// and the position of that event.
async fn read_to_sent_event(
    app: &Client,
    name: &str,
    after: &FeedPosition,
    run: &TaskRunId,
) -> (Vec<EventAtPosition<FeedEvent>>, FeedPosition) {
    let mut seen = Vec::new();
    let mut after = after.clone();
    let bound = chrono::Duration::from_std(END_BOUND).expect("the bound fits");
    let deadline = database_time(app).await + bound;
    while database_time(app).await < deadline {
        match app
            .feed()
            .acknowledge_and_read(name, &after, FEED_WAIT)
            .await
        {
            FeedReadOutcome::FeedEmpty { .. } => {}
            FeedReadOutcome::FeedWindow {
                events,
                last_position,
            } => {
                for item in events {
                    let position = item.position.clone();
                    let found = matches!(
                        &item.event,
                        FeedEvent::TaskRun(TaskRunEvent::Sent { run_id: of, .. }) if of == run
                    );
                    seen.push(item);
                    if found {
                        return (seen, position);
                    }
                }
                after = last_position;
            }
            other @ (FeedReadOutcome::NotRead(_) | FeedReadOutcome::MaybeAcknowledged(_)) => {
                panic!("feed read of {name}: {other:?}")
            }
        }
    }
    panic!("no sent event of {run} within {END_BOUND:?}: {seen:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_a_reader_never_skips_an_event_that_commits_after_a_later_one() {
    let mut scenario = Scenario::start(WORKER, "obs01_commit_order")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let notices = std::env::temp_dir().join(format!(
        "perennial-e2e-obs01-order-notices-{}-{}.txt",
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
    let start = match app
        .feed()
        .register("order", FeedStart::Now, READER_LAG)
        .await
    {
        FeedRegisterOutcome::ReaderRegistered { position } => position,
        other => panic!("register reader order: {other:?}"),
    };
    let pack = |order_id: &str, item: &str| {
        fulfilment::pack_item_call(
            PLAN,
            PackItemIn {
                order_id: order_id.to_owned(),
                item: item.to_owned(),
                damaged: false,
            },
        )
    };
    // A send in a caller transaction does not open a partition range. This run opens it.
    let warm = match when_range_open(async || app.send(pack("f0", "w")).await).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the first send: {other:?}"),
    };
    let mut connection = ledger::connect(&url)
        .await
        .expect("a connection of the caller");
    let mut pg_tx = connection
        .transaction()
        .await
        .expect("begin the transaction");
    // The scenario database ends a session that idles in a transaction; this one does so on purpose.
    pg_tx
        .batch_execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        .await
        .expect("let the transaction stand idle");
    // The first send writes its feed row in this transaction, which stays open.
    let first = app
        .transaction(&mut pg_tx)
        .now()
        .send(pack("f1", "a"))
        .await
        .expect("the send in the open transaction");
    // The second send writes its row later and commits at once.
    let second = when_range_open(async || app.send(pack("f2", "b")).await).await;
    let second = match second {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the second send: {other:?}"),
    };
    let (seen, after_second) = read_to_sent_event(&app, "order", &start, second.id()).await;
    // guarantee: O2
    assert!(
        !sent_runs(&seen).contains(first.run.id()),
        "the reader saw a send that was not committed"
    );
    pg_tx.commit().await.expect("commit the first send");
    // The transaction is committed. The reader goes on from its position after the second send.
    let (later, _) = read_to_sent_event(&app, "order", &after_second, first.run.id()).await;
    // guarantee: O2
    assert!(
        sent_runs(&later).contains(first.run.id()),
        "the reader never got the send that committed after its position"
    );
    let whole = read_all(&app, "order", &start, FEED_WAIT).await;
    let order: Vec<TaskRunId> = sent_runs(&whole)
        .into_iter()
        .filter(|run| run == first.run.id() || run == second.id())
        .collect();
    // guarantee: O2
    assert_eq!(
        order,
        vec![second.id().clone(), first.run.id().clone()],
        "feed order of the two sends"
    );
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("open the pack gate");
    for run in [&warm, &first.run, &second] {
        let end = app.wait(run, END_BOUND).await;
        assert!(
            matches!(end, Ok(WaitAnswer::Completed(_))),
            "{}: {end:?}",
            run.id()
        );
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    let _removed_file = std::fs::remove_file(&notices);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_the_feed_holds_the_end_of_a_skipped_task_node() {
    let mut scenario = Scenario::start(WORKER, "obs01_skipped_node")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let notices = std::env::temp_dir().join(format!("obs01-skipped-{}.txt", uuid::Uuid::new_v4()));
    std::fs::write(&notices, "").expect("the notices file");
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
        .expect("the worker starts");
    let app = producer(fulfilment::definitions(PLAN), &url).expect("the producer");
    wait_for_workers(&app, 1).await;
    let feed_start = watch_feed(&app, "skipped_node").await;
    ledger::open_gate(&url, PACK_GATE)
        .await
        .expect("open the pack gate");
    // The damaged item fails its node, so the node that seals the box never runs.
    let run = start_run(&app, || {
        fulfilment::pack_order_call(PackIn {
            order_id: "s1".to_owned(),
            items: vec!["a".to_owned(), "b".to_owned()],
            damaged_item: Some("b".to_owned()),
        })
    })
    .await;
    let end = wait_for_end(&app, &run, END_BOUND).await;
    assert!(matches!(end, Err(WaitError::NotCompleted(_))), "{end:?}");
    let skipped: Vec<u32> = invariants::steps(&app, &run)
        .await
        .iter()
        .filter(|step| matches!(step, StepFacts::Skipped(_)))
        .map(StepFacts::number)
        .collect();
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    let recorded: Vec<(u32, StepStateCode)> = feed_since(&app, "skipped_node", &feed_start)
        .await
        .into_iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
                run_id: of,
                step,
                state,
                ..
            }) if &of == run.id() => Some((step, state)),
            _ => None,
        })
        .collect();
    // A skipped node made no task run, so only a step event can tell its end.
    // guarantee: E11p
    assert_eq!(
        recorded,
        vec![(skipped[0], StepStateCode::Skipped)],
        "feed end of the skipped node"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    let _removed_file = std::fs::remove_file(&notices);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obs_01_the_feed_holds_a_refused_version_move() {
    let mut scenario = Scenario::start(WORKER, "obs01_refused_move")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection {
        program: Program::VersionRefusal,
        mode: Mode::SharedAsync,
        build: Build::Standard,
    };
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let app = producer(version_refusal::definitions(), &url).expect("the producer");
    let _worker = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let feed_start = watch_feed(&app, "refused_move").await;
    let input = MoveIn {
        label: "m1".to_owned(),
    };
    let run = match when_range_open(async || {
        app.start(version_refusal::version_one_call(input.clone()))
            .await
    })
    .await
    {
        perennial::StartOutcome::Started(started) => started.run,
        other => panic!("start obs01_refused_move: {other:?}"),
    };
    wait_suspended_in(
        &app,
        &run,
        StepKind::WaitForFirst,
        "the run waiting for its signal",
    )
    .await;
    match app
        .move_to_version(&run, 2, "a version with another first step")
        .await
    {
        VersionMoveOutcome::VersionMoveRecorded(recorded) => assert_eq!(recorded.version, 2),
        other => panic!("move to version 2: {other:?}"),
    }
    match app
        .signal(
            &run,
            MOVE_GO.with_match_key(
                MoveGo {
                    label: "m1".to_owned(),
                },
                "m1",
            ),
        )
        .await
    {
        SignalOutcome::Signaled(_) => {}
        other => panic!("signal m1: {other:?}"),
    }
    let end = wait_for_end(&app, &run, END_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the run did not complete: {failure:?}"));
    assert_eq!(end, input);
    let fed = feed_since(&app, "refused_move", &feed_start).await;
    let applied: Vec<WorkflowRunId> = fed
        .iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::CommandApplied { run_id: run, .. }) => {
                Some(run.clone())
            }
            _ => None,
        })
        .collect();
    // The move is a command that changes no state: it has its own event.
    // guarantee: E11p
    assert_eq!(applied, vec![run.id().clone()], "feed applied commands");
    let refused: Vec<(WorkflowRunId, u16)> = fed
        .into_iter()
        .filter_map(|event| match event {
            FeedEvent::WorkflowRun(WorkflowRunEvent::VersionMoveRefused {
                run_id: run,
                version,
                ..
            }) => Some((run, version)),
            _ => None,
        })
        .collect();
    // guarantee: E11p
    assert_eq!(
        refused,
        vec![(run.id().clone(), 2)],
        "feed refused version moves"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(scenario, [SharedAsync => obs_01_shared_async]);
