//! Scenario MIX-03: a dispatch across the three seat kinds under stops.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptEnded, BuiltInCode, Client, CommandOutcome, Origin, ReasonCode, RunDeadline,
    RunEndKind, RunId, RunningSteps, SignalDelivery, SignalOutcome, StepKind, WaitAnswer,
    WaitError, WakeUpEndCode,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, Waited, body_key, completed_text, effect_set,
};
use perennial_e2e::ledger;
use perennial_e2e::mix;
use perennial_e2e::mix_helpers::{
    has_reason_code, start_pid, wait_open_step, wait_step_run_id, wake_up_ends,
};
use perennial_e2e::mod_helpers::{end_code, ended_attempt, send_task};
use perennial_e2e::programs::stops::{
    self as program, APPROVED, APPROVER, Approved, BlockIn, Blocked, Dispatch, DispatchRef,
    FulfilRef, PACK_GATE, PackItemRef, PackOrderRef, Packed, QUOTE_GATE, Report, SEAL_GATE,
    Shipment,
};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DISPATCH_DEADLINE: Duration = Duration::from_secs(6);
const BLOCK_SECONDS: f64 = 30.0;
const DISPATCH_ITEMS: [&str; 2] = ["a", "b"];

fn expected_report(dispatch_id: &str) -> Report {
    Report {
        dispatch_id: dispatch_id.to_owned(),
        shipped: true,
    }
}

fn items() -> Vec<String> {
    DISPATCH_ITEMS
        .iter()
        .map(|item| (*item).to_owned())
        .collect()
}

fn expected_stops_effects(dispatch_id: &str) -> perennial_e2e::invariants::EffectSet {
    let key_a = format!("{dispatch_id}:a");
    let key_b = format!("{dispatch_id}:b");
    effect_set(&[
        ("quote", &[dispatch_id]),
        ("pack", &[key_a.as_str(), key_b.as_str()]),
        ("seal", &[dispatch_id]),
        ("ship", &[dispatch_id]),
        ("summary", &[dispatch_id]),
    ])
}

async fn open_gate(url: &str, gate: &str) {
    match ledger::open_gate(url, gate).await {
        Ok(()) => {}
        Err(error) => panic!("open gate {gate}: {error}"),
    }
}

async fn dispatch_at_the_quote(
    url: &str,
    app: &Client,
    dispatch_id: &str,
    hold_seal: bool,
    deadline: Option<Duration>,
) -> (DispatchRef, FulfilRef) {
    let input = Dispatch {
        dispatch_id: dispatch_id.to_owned(),
        items: items(),
        hold_seal,
    };
    let root = match deadline {
        Some(deadline) => {
            mix::start_run(app, || {
                program::dispatch_call(input.clone()).deadline(RunDeadline::After(deadline))
            })
            .await
        }
        None => mix::start_run(app, || program::dispatch_call(input.clone())).await,
    };
    let order_id = invariants::workflow_id(
        wait_step_run_id(
            app,
            &root,
            StepAddress::Node("order"),
            "the run of node order",
        )
        .await,
        "node order",
    );
    let order = program::fulfil_ref(order_id);
    let _quote_starts = mix::wait_body_starts(url, "quote", dispatch_id, 1).await;
    (root, order)
}

async fn approve(app: &Client, order: &FulfilRef, dispatch_id: &str) {
    let sent = app
        .signal(
            order,
            APPROVED.with_match_key(
                Approved {
                    approver: APPROVER.to_owned(),
                },
                dispatch_id,
            ),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(_) => {}
        other => panic!("signal to {dispatch_id}: {other:?}"),
    }
}

async fn pack_runs(
    app: &Client,
    order: &FulfilRef,
) -> (PackOrderRef, BTreeMap<String, PackItemRef>) {
    let graph_id = invariants::workflow_id(
        wait_step_run_id(
            app,
            order,
            StepAddress::Number(2),
            "the child graph pack_order",
        )
        .await,
        "pack_order",
    );
    let graph = program::pack_order_ref(graph_id);
    let mut runs = BTreeMap::new();
    for item in DISPATCH_ITEMS {
        let node = format!("pack_{item}");
        let id = invariants::task_id(
            wait_step_run_id(app, &graph, StepAddress::Node(&node), &node).await,
            &node,
        );
        let _previous = runs.insert(item.to_owned(), program::pack_item_ref(id));
    }
    (graph, runs)
}

async fn check_completed_dispatch(
    app: &Client,
    root: &DispatchRef,
    order: &FulfilRef,
    dispatch_id: &str,
    end: &Report,
) -> PackOrderRef {
    // guarantee: X1
    assert_eq!(end, &expected_report(dispatch_id));
    invariants::check_workflow_end(
        app,
        root,
        RunEndKind::Completed,
        &completed_text(&expected_report(dispatch_id)),
    )
    .await;
    let shipment = Shipment {
        order_id: dispatch_id.to_owned(),
        approver: APPROVER.to_owned(),
    };
    invariants::check_workflow_end(
        app,
        order,
        RunEndKind::Completed,
        &completed_text(&shipment),
    )
    .await;
    let node = app
        .step(root, "order".to_owned(), program::fulfil_definition())
        .await
        .expect("node order");
    let node_number = node.facts.number();
    match node.outcome {
        Some(Ok(value)) => {
            // guarantee: X7
            assert_eq!(value, shipment)
        }
        Some(Err(other)) => panic!("node order outcome: {other:?}"),
        None => panic!("node order has no outcome"),
    }
    let (graph, _runs) = pack_runs(app, order).await;
    let packed = Packed {
        order_id: dispatch_id.to_owned(),
        items: items(),
    };
    invariants::check_workflow_end(app, &graph, RunEndKind::Completed, &completed_text(&packed))
        .await;
    invariants::check_signals_once(
        app,
        order,
        &[(
            SignalDelivery::Delivered,
            invariants::SignalResolution::Consumed,
        )],
    )
    .await;
    invariants::check_origin(
        app,
        order,
        &Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(node_number),
        },
    )
    .await;
    invariants::check_no_stuck_run(app).await;
    graph
}

fn cancelled_by_operator(waited: &Waited<DispatchRef>) -> bool {
    has_reason_code::<DispatchRef>(waited, ReasonCode::CancelledByOperator)
}

fn deadline_passed(waited: &Waited<DispatchRef>) -> bool {
    has_reason_code::<DispatchRef>(waited, ReasonCode::WorkflowRunDeadlinePassed)
}

fn cancelled_by_parent(waited: &Waited<FulfilRef>) -> bool {
    has_reason_code::<FulfilRef>(waited, ReasonCode::CancelledByParent)
}

async fn scenario() -> (Scenario, String, Client, Mode) {
    let scenario = Scenario::start(WORKER, "mix03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let app = producer(program::definitions(mode), &url).expect("the producer");
    (scenario, url, app, mode)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_03_the_kill_of_an_isolated_pack_child_leaves_the_thread_durable_waiting_on_its_child_graph()
 {
    let (mut scenario, url, app, mode) = scenario().await;
    let dispatch_id = "d-kill";
    let selection = Selection::standard(Program::Stops, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let worker_id = live_worker_id(&app, worker_pid).await;
    let (root, order) = dispatch_at_the_quote(&url, &app, dispatch_id, false, None).await;
    open_gate(&url, QUOTE_GATE).await;
    for item in DISPATCH_ITEMS {
        let key = format!("{dispatch_id}:{item}");
        let _starts = mix::wait_body_starts(&url, "pack", &key, 1).await;
    }
    let victim = start_pid(&url, "pack", &format!("{dispatch_id}:a"), 1).await;
    let other = start_pid(&url, "pack", &format!("{dispatch_id}:b"), 1).await;
    // guarantee: W3
    assert_ne!(victim, other, "two isolated pack bodies ran in one process");
    mix::kill_child(scenario.workers.get(worker), victim);
    let _retry = mix::wait_body_starts(&url, "pack", &format!("{dispatch_id}:a"), 2).await;
    open_gate(&url, PACK_GATE).await;
    wait_open_step(
        &app,
        &order,
        StepKind::WaitForFirst,
        "fulfil waiting for its approval",
    )
    .await;
    approve(&app, &order, dispatch_id).await;
    let end = match app.wait(&root, perennial_e2e::liveness::STEP_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the dispatch did not complete: {}",
            invariants::wait_text::<DispatchRef>(&other)
        ),
    };
    let (graph, runs) = pack_runs(&app, &order).await;
    let _graph = check_completed_dispatch(&app, &root, &order, dispatch_id, &end).await;
    invariants::check_effects_once(&url, &expected_stops_effects(dispatch_id)).await;
    let key_a = format!("{dispatch_id}:a");
    let key_b = format!("{dispatch_id}:b");
    let expected_starts: BTreeMap<BodyKey, usize> = [
        (body_key("quote", dispatch_id), 1),
        (body_key("pack", &key_a), 2),
        (body_key("pack", &key_b), 1),
        (body_key("seal", dispatch_id), 1),
        (body_key("ship", dispatch_id), 1),
        (body_key("summary", dispatch_id), 1),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    let attempts = invariants::attempts(&app, &runs["a"]).await;
    // guarantee: R32p
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    let lost = ended_attempt(&attempts[0], "pack a");
    // guarantee: C16
    assert_eq!(
        end_code(&lost),
        BuiltInCode::AttemptCrashedItsChildProcess,
        "{lost:?}"
    );
    // guarantee: D60p
    assert_eq!(lost.worker, worker_id, "the loss is on {}", lost.worker);
    // guarantee: RR4
    assert_eq!(
        invariants::attempts(&app, &runs["b"]).await.len(),
        1,
        "the other pack lost an attempt"
    );
    assert_eq!(
        mix::lost_wake_up_codes(&app, &root).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of the root was lost"
    );
    assert_eq!(
        mix::lost_wake_up_codes(&app, &order).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of fulfil was lost"
    );
    assert_eq!(
        mix::lost_wake_up_codes(&app, &graph).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of the graph was lost"
    );
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn stop_dispatch_while_thread_wake_up_runs(
    url: &str,
    app: &Client,
    root: &DispatchRef,
    order: &FulfilRef,
    by_cancel: bool,
) -> (
    chrono::DateTime<chrono::Utc>,
    Waited<DispatchRef>,
    Waited<FulfilRef>,
) {
    let root_cause = if by_cancel {
        let cancelled = app
            .cancel(
                root,
                RunningSteps::StopRunningSteps,
                "operator stops the dispatch",
            )
            .await;
        assert!(
            matches!(cancelled, CommandOutcome::Applied { .. }),
            "the cancel: {cancelled:?}"
        );
        perennial::StateChangeCause::EndingByOperatorCancel
    } else {
        perennial::StateChangeCause::EndingByDeadline
    };
    let root_ending_at = mix::wait_state_change(
        app,
        root,
        perennial::WorkflowRunStateCode::Ending,
        root_cause,
    )
    .await;
    mix::wait_not_ended(app, root).await;
    mix::wait_not_ended(app, order).await;
    let applied = ledger::effects(url).await.expect("the ledger effects");
    assert!(
        !applied.iter().any(|effect| effect.effect == "quote"),
        "the inline step ended before its gate opened"
    );
    open_gate(url, QUOTE_GATE).await;
    let root_end = app.wait(root, perennial_e2e::liveness::STEP_BOUND).await;
    let order_end = app.wait(order, perennial_e2e::liveness::STEP_BOUND).await;
    (root_ending_at, root_end, order_end)
}

#[allow(clippy::too_many_arguments)]
async fn check_stopped_dispatch(
    url: &str,
    app: &Client,
    root: &DispatchRef,
    order: &FulfilRef,
    dispatch_id: &str,
    by_cancel: bool,
    root_ending_at: chrono::DateTime<chrono::Utc>,
    root_end: &Waited<DispatchRef>,
    order_end: &Waited<FulfilRef>,
) {
    let root_matches: &dyn Fn(&Waited<DispatchRef>) -> bool = if by_cancel {
        &cancelled_by_operator
    } else {
        &deadline_passed
    };
    let root_kind = if by_cancel {
        RunEndKind::Cancelled
    } else {
        RunEndKind::DeadlinePassed
    };
    assert!(root_matches(root_end), "the root outcome");
    assert!(cancelled_by_parent(order_end), "the order outcome");
    let _waited =
        invariants::check_end_reads(app, root, root_kind, |waited| root_matches(waited), "root")
            .await;
    let _waited = invariants::check_end_reads(
        app,
        order,
        RunEndKind::Cancelled,
        cancelled_by_parent,
        "order",
    )
    .await;
    let order_events = invariants::history(app, order).await;
    let quote_applied_at = mix::effect_time(url, "quote", dispatch_id).await;
    let wake_ups = wake_up_ends(&order_events);
    assert!(!wake_ups.is_empty(), "fulfil has no ended wake-up");
    assert!(
        wake_ups[0].0 >= quote_applied_at,
        "the first wake-up of fulfil ended at {}, before its inline step applied its effect at {quote_applied_at}",
        wake_ups[0].0
    );
    assert_eq!(
        wake_ups[wake_ups.len() - 1].2,
        WakeUpEndCode::WorkflowRunEnded,
        "the last wake-up of fulfil"
    );
    let order_end_event = mix::end_event_time(&order_events);
    assert!(
        root_ending_at <= quote_applied_at && quote_applied_at <= order_end_event,
        "root ending {root_ending_at}, quote effect {quote_applied_at}, order end {order_end_event}"
    );
    let steps = invariants::steps(app, order).await;
    for step in &steps {
        assert!(
            matches!(step.kind(), StepKind::InlineTask | StepKind::Child),
            "fulfil went past its next recorded call: {steps:?}"
        );
    }
    for step in &steps {
        if step.kind() == StepKind::Child {
            let number = step.number();
            let graph_id = invariants::workflow_id(
                wait_step_run_id(
                    app,
                    order,
                    StepAddress::Number(number),
                    "the child graph of fulfil",
                )
                .await,
                "pack_order",
            );
            let graph = program::pack_order_ref(graph_id);
            let graph_end = app.wait(&graph, Duration::ZERO).await;
            match &graph_end {
                Err(WaitError::NotCompleted(_)) => {}
                other => panic!(
                    "the child graph of a stopped fulfil: {}",
                    invariants::wait_text::<PackOrderRef>(other)
                ),
            }
        }
    }
    let applied: BTreeSet<String> = ledger::effects(url)
        .await
        .expect("the ledger effects")
        .into_iter()
        .map(|effect| effect.effect)
        .collect();
    let expected: BTreeSet<String> = ["quote"].into_iter().map(str::to_owned).collect();
    assert_eq!(applied, expected, "effects of a stopped dispatch");
    assert!(
        ledger::repeats(url)
            .await
            .expect("the ledger repeats")
            .is_empty(),
        "an effect was applied twice"
    );
    let starts = invariants::ledger_starts(url, None).await;
    let quote_starts = starts.iter().filter(|start| start.body == "quote").count();
    assert_eq!(quote_starts, 1, "quote starts: {starts:?}");
    assert!(
        !starts
            .iter()
            .any(|start| matches!(start.body.as_str(), "seal" | "ship" | "summary")),
        "work after the stop: {starts:?}"
    );
    let pack_keys: Vec<String> = starts
        .iter()
        .filter(|start| start.body == "pack")
        .map(|start| start.key.clone())
        .collect();
    let distinct: BTreeSet<String> = pack_keys.iter().cloned().collect();
    assert_eq!(
        distinct.len(),
        pack_keys.len(),
        "a cancelled pack body was started twice: {pack_keys:?}"
    );
    invariants::check_signals_once(app, order, &[]).await;
    invariants::check_no_stuck_run(app).await;
}

async fn run_stopped_dispatch(dispatch_id: &str, by_cancel: bool) -> Vec<perennial::HistoryRow> {
    let (mut scenario, url, app, mode) = scenario().await;
    let selection = Selection::standard(Program::Stops, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let deadline = if by_cancel {
        None
    } else {
        Some(DISPATCH_DEADLINE)
    };
    let (root, order) = dispatch_at_the_quote(&url, &app, dispatch_id, false, deadline).await;
    let (root_ending_at, root_end, order_end) =
        stop_dispatch_while_thread_wake_up_runs(&url, &app, &root, &order, by_cancel).await;
    check_stopped_dispatch(
        &url,
        &app,
        &root,
        &order,
        dispatch_id,
        by_cancel,
        root_ending_at,
        &root_end,
        &order_end,
    )
    .await;
    let history = invariants::history(&app, &root).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    history
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_03_a_cancel_of_the_root_waits_for_the_inline_step_of_the_thread_wake_up() {
    let _history = run_stopped_dispatch("d-cancel", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_03_a_deadline_of_the_root_waits_for_the_inline_step_of_the_thread_wake_up() {
    let _history = run_stopped_dispatch("d-deadline", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_03_a_run_ending_by_its_deadline_has_no_idle_wake_ups() {
    let events = run_stopped_dispatch("d-idle", false).await;
    let idle: Vec<_> = wake_up_ends(&events)
        .into_iter()
        .filter(|(_, steps_recorded, ended_how)| {
            *steps_recorded == 0
                && matches!(ended_how, WakeUpEndCode::Suspended | WakeUpEndCode::ReArmed)
        })
        .collect();
    assert!(
        idle.is_empty(),
        "{} wake-ups of the root recorded nothing and suspended",
        idle.len()
    );
}

struct BlockedDispatchRun {
    culprit_first_attempt: AttemptEnded,
    neighbour_first_attempt: AttemptEnded,
    pack_order_wake_up_losses: Vec<WakeUpEndCode>,
}

async fn run_blocked_dispatch_event(dispatch_id: &str) -> BlockedDispatchRun {
    let (mut scenario, url, app, mode) = scenario().await;
    let selection = Selection::standard(Program::Stops, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let _worker_id = live_worker_id(&app, worker_pid).await;
    let (root, order) = dispatch_at_the_quote(&url, &app, dispatch_id, true, None).await;
    open_gate(&url, QUOTE_GATE).await;
    for item in DISPATCH_ITEMS {
        let key = format!("{dispatch_id}:{item}");
        let _starts = mix::wait_body_starts(&url, "pack", &key, 1).await;
    }
    open_gate(&url, PACK_GATE).await;
    let _seal_starts = mix::wait_body_starts(&url, "seal", dispatch_id, 1).await;
    let culprit = send_task(&app, || {
        program::blocker_call(BlockIn {
            order_id: dispatch_id.to_owned(),
            seconds: BLOCK_SECONDS,
        })
    })
    .await;
    let _block_starts = mix::wait_body_starts(&url, "block", dispatch_id, 1).await;
    let _seal_retry = mix::wait_body_starts(&url, "seal", dispatch_id, 2).await;
    open_gate(&url, SEAL_GATE).await;
    wait_open_step(
        &app,
        &order,
        StepKind::WaitForFirst,
        "fulfil waiting for its approval",
    )
    .await;
    approve(&app, &order, dispatch_id).await;
    let end = match app.wait(&root, mix::LOOP_BLOCK_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the dispatch did not complete: {}",
            invariants::wait_text::<DispatchRef>(&other)
        ),
    };
    let culprit_end = match app.wait(&culprit, mix::LOOP_BLOCK_BOUND).await {
        Ok(WaitAnswer::Completed(end)) => end,
        other => panic!(
            "the culprit did not complete: {}",
            invariants::wait_text::<program::BlockerRef>(&other)
        ),
    };
    let graph = check_completed_dispatch(&app, &root, &order, dispatch_id, &end).await;
    assert_eq!(
        culprit_end,
        Blocked {
            order_id: dispatch_id.to_owned()
        }
    );
    let (_graph, runs) = pack_runs(&app, &order).await;
    let seal_id = invariants::task_id(
        wait_step_run_id(&app, &graph, StepAddress::Node("seal"), "node seal").await,
        "node seal",
    );
    let seal_run = program::seal_ref(seal_id);
    let key_a = format!("{dispatch_id}:a");
    let key_b = format!("{dispatch_id}:b");
    let mut expected_effects = expected_stops_effects(dispatch_id);
    let _inserted = expected_effects.insert(
        "block".to_owned(),
        [dispatch_id.to_owned()].into_iter().collect(),
    );
    invariants::check_effects_once(&url, &expected_effects).await;
    let expected_starts: BTreeMap<BodyKey, usize> = [
        (body_key("quote", dispatch_id), 1),
        (body_key("pack", &key_a), 1),
        (body_key("pack", &key_b), 1),
        (body_key("seal", dispatch_id), 2),
        (body_key("ship", dispatch_id), 1),
        (body_key("summary", dispatch_id), 1),
        (body_key("block", dispatch_id), 2),
    ]
    .into_iter()
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    for (item, run) in &runs {
        assert_eq!(
            invariants::attempts(&app, run).await.len(),
            1,
            "pack {item} of another mode lost an attempt"
        );
    }
    assert_eq!(
        mix::lost_wake_up_codes(&app, &order).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of the thread durable was lost"
    );
    assert_eq!(
        mix::lost_wake_up_codes(&app, &root).await,
        Vec::<WakeUpEndCode>::new(),
        "a wake-up of the graph was lost"
    );
    let culprit_attempts = invariants::attempts(&app, &culprit).await;
    let seal_attempts = invariants::attempts(&app, &seal_run).await;
    for (name, attempts) in [("culprit", &culprit_attempts), ("seal", &seal_attempts)] {
        assert_eq!(attempts.len(), 2, "{name}: {attempts:?}");
        let _first = ended_attempt(&attempts[0], name);
        let second = ended_attempt(&attempts[1], name);
        assert!(
            matches!(second.end, AttemptEnd::Completed { .. }),
            "{name}: {second:?}"
        );
    }
    let pack_order_wake_up_losses = mix::lost_wake_up_codes(&app, &graph).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
    BlockedDispatchRun {
        culprit_first_attempt: ended_attempt(&culprit_attempts[0], "culprit"),
        neighbour_first_attempt: ended_attempt(&seal_attempts[0], "seal"),
        pack_order_wake_up_losses,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_03_a_blocked_shared_loop_costs_only_its_own_child_and_the_thread_durable_goes_on() {
    let found = run_blocked_dispatch_event("d-block").await;
    assert_eq!(
        end_code(&found.culprit_first_attempt),
        BuiltInCode::TaskBlockedEventLoop,
        "{:?}",
        found.culprit_first_attempt
    );
    assert_eq!(
        end_code(&found.neighbour_first_attempt),
        BuiltInCode::NeighbourBlockedLoop,
        "{:?}",
        found.neighbour_first_attempt
    );
    assert!(
        found
            .pack_order_wake_up_losses
            .iter()
            .all(|code| *code == WakeUpEndCode::KilledAsNeighbourOfBlockedLoop),
        "{:?}",
        found.pack_order_wake_up_losses
    );
    assert!(
        found.pack_order_wake_up_losses.len() <= 1,
        "{:?}",
        found.pack_order_wake_up_losses
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mix_03_a_blocked_shared_loop_names_the_culprit_and_the_neighbour() {
    let found = run_blocked_dispatch_event("d-name").await;
    assert_eq!(
        end_code(&found.culprit_first_attempt),
        BuiltInCode::TaskBlockedEventLoop,
        "{:?}",
        found.culprit_first_attempt
    );
    assert_eq!(
        end_code(&found.neighbour_first_attempt),
        BuiltInCode::NeighbourBlockedLoop,
        "{:?}",
        found.neighbour_first_attempt
    );
}
