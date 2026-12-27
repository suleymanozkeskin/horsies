//! Scenario FLT-07: the flagship program on the test runtime, dying at each named engine commit point and recovered
//! by a fresh worker.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, CrashPoint, EndedBy, RunEndKind, SignalOutcome,
    StartOutcome, TestRuntime, TestSettings, WaitAnswer, WakeUpEndCode, WorkerEntry,
    WorkflowRunEvent, sets::TestRuntimeReason,
};
use perennial_e2e::harness::Scenario;
use perennial_e2e::invariants::{
    self, LostAttempts, StepAddress, body_key, completed_text, effect_set, failed_text, task_id,
    workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::programs::sweep::{
    self as program, APPROVED, Approved, BATCH_ID, Batch, BatchReport, DB_ROWS_SCHEMA, Order,
    OrderError, PackOrderRef, Shipment,
};

const IDLE_STEPS: u32 = 5_000;
const DRIVE_ROUNDS: usize = 12;
const CLOCK_ADVANCE: Duration = Duration::from_secs(60);
const APPROVER: &str = "ops";

#[derive(Debug, Clone, Copy)]
struct Effect {
    worker_replaced: bool,
    lost_attempts: usize,
    lost_wake_ups: usize,
    start_reply_lost: bool,
    extra_database_steps: usize,
}

impl Effect {
    const fn new(worker_replaced: bool, lost_attempts: usize, lost_wake_ups: usize) -> Effect {
        Effect {
            worker_replaced,
            lost_attempts,
            lost_wake_ups,
            start_reply_lost: false,
            extra_database_steps: 0,
        }
    }
}

/// What a crash at a point leaves in the history of the program.
enum PointInProgram {
    Reached(Effect),
    /// The program never does the work of the point. A test that arms it gets the defect of an armed fault that never
    /// happened, so the sweep leaves it out.
    NotReached,
}

fn point_in_program(point: CrashPoint) -> PointInProgram {
    PointInProgram::Reached(match point {
        CrashPoint::AfterSendCommit => Effect {
            start_reply_lost: true,
            ..Effect::new(true, 0, 0)
        },
        CrashPoint::AfterClaimCommit => Effect::new(true, 0, 0),
        CrashPoint::AfterBeginCommit => Effect::new(true, 1, 0),
        CrashPoint::ChildProcessDiesInBody => Effect::new(false, 1, 0),
        CrashPoint::BeforeEndCommit => Effect::new(true, 1, 0),
        CrashPoint::AfterEndCommit => Effect::new(true, 0, 0),
        CrashPoint::AfterWakeUpClaimCommit => Effect::new(true, 0, 0),
        CrashPoint::AfterWakeUpBeginCommit => Effect::new(true, 0, 1),
        CrashPoint::ChildProcessDiesInWakeUp => Effect::new(false, 0, 0),
        CrashPoint::BeforeWakeUpSliceCommit => Effect::new(true, 0, 1),
        CrashPoint::AfterWakeUpSliceCommit => Effect::new(true, 0, 0),
        CrashPoint::AfterFrontierCommit => Effect::new(true, 0, 1),
        CrashPoint::BeforeDatabaseStepCommit => Effect {
            extra_database_steps: 1,
            ..Effect::new(true, 0, 1)
        },
        CrashPoint::AfterRunEndBeforeNotice => Effect::new(true, 0, 0),
        // No run of the program is quarantined, calls another run, or starts a new segment.
        CrashPoint::AfterQuarantineCommit
        | CrashPoint::AfterRecordedCallCommit
        | CrashPoint::AfterSegmentCommit => return PointInProgram::NotReached,
    })
}

fn point_name(point: CrashPoint) -> &'static str {
    match point {
        CrashPoint::AfterSendCommit => "AfterSendCommit",
        CrashPoint::AfterClaimCommit => "AfterClaimCommit",
        CrashPoint::AfterBeginCommit => "AfterBeginCommit",
        CrashPoint::ChildProcessDiesInBody => "ChildProcessDiesInBody",
        CrashPoint::BeforeEndCommit => "BeforeEndCommit",
        CrashPoint::AfterEndCommit => "AfterEndCommit",
        CrashPoint::AfterWakeUpClaimCommit => "AfterWakeUpClaimCommit",
        CrashPoint::AfterWakeUpBeginCommit => "AfterWakeUpBeginCommit",
        CrashPoint::ChildProcessDiesInWakeUp => "ChildProcessDiesInWakeUp",
        CrashPoint::BeforeWakeUpSliceCommit => "BeforeWakeUpSliceCommit",
        CrashPoint::AfterWakeUpSliceCommit => "AfterWakeUpSliceCommit",
        CrashPoint::AfterFrontierCommit => "AfterFrontierCommit",
        CrashPoint::AfterRecordedCallCommit => "AfterRecordedCallCommit",
        CrashPoint::BeforeDatabaseStepCommit => "BeforeDatabaseStepCommit",
        CrashPoint::AfterSegmentCommit => "AfterSegmentCommit",
        CrashPoint::AfterQuarantineCommit => "AfterQuarantineCommit",
        CrashPoint::AfterRunEndBeforeNotice => "AfterRunEndBeforeNotice",
    }
}

const ALL_POINTS: [CrashPoint; 17] = [
    CrashPoint::AfterSendCommit,
    CrashPoint::AfterClaimCommit,
    CrashPoint::AfterBeginCommit,
    CrashPoint::ChildProcessDiesInBody,
    CrashPoint::BeforeEndCommit,
    CrashPoint::AfterEndCommit,
    CrashPoint::AfterWakeUpClaimCommit,
    CrashPoint::AfterWakeUpBeginCommit,
    CrashPoint::ChildProcessDiesInWakeUp,
    CrashPoint::BeforeWakeUpSliceCommit,
    CrashPoint::AfterWakeUpSliceCommit,
    CrashPoint::AfterFrontierCommit,
    CrashPoint::AfterRecordedCallCommit,
    CrashPoint::BeforeDatabaseStepCommit,
    CrashPoint::AfterSegmentCommit,
    CrashPoint::AfterQuarantineCommit,
    CrashPoint::AfterRunEndBeforeNotice,
];

#[test]
fn flt_07_the_specification_names_every_crash_point() {
    let names: BTreeSet<&'static str> = ALL_POINTS.iter().map(|point| point_name(*point)).collect();
    // guarantee: P8-11
    assert_eq!(names.len(), ALL_POINTS.len(), "duplicate point names");
    for point in ALL_POINTS {
        let _in_program = point_in_program(point);
    }
}

fn batch() -> Batch {
    let order = |order_id: &str, items: &[&str], damaged_item: Option<&str>| Order {
        order_id: order_id.to_owned(),
        items: items.iter().map(|item| (*item).to_owned()).collect(),
        damaged_item: damaged_item.map(str::to_owned),
    };
    Batch {
        batch_id: BATCH_ID.to_owned(),
        orders: vec![
            order("o1", &["a", "b", "c"], None),
            order("o2", &["d", "e"], None),
            order("o3", &["f", "g", "h"], Some("g")),
        ],
    }
}

fn expected_report() -> BatchReport {
    BatchReport {
        batch_id: BATCH_ID.to_owned(),
        shipped: vec!["o1".to_owned(), "o2".to_owned()],
        failed: vec![("o3".to_owned(), "PACK_FAILED".to_owned())],
    }
}

fn expected_effects() -> invariants::EffectSet {
    effect_set(&[
        ("price", &["b1"]),
        ("reserve", &["o1", "o2", "o3"]),
        (
            "pack",
            &["o1:a", "o1:b", "o1:c", "o2:d", "o2:e", "o3:f", "o3:h"],
        ),
        ("seal", &["o1", "o2"]),
        ("ship", &["o1", "o2"]),
        ("summary", &["b1"]),
    ])
}

fn normal_starts() -> BTreeMap<invariants::BodyKey, usize> {
    let mut normal: BTreeMap<invariants::BodyKey, usize> = [
        (body_key("price", "b1"), 2),
        (body_key("summary", "b1"), 1),
        (body_key("dbstep", "o1"), 1),
        (body_key("dbstep", "o2"), 1),
        (body_key("dbstep", "o3"), 1),
        (body_key("seal", "o1"), 1),
        (body_key("seal", "o2"), 1),
        (body_key("ship", "o1"), 1),
        (body_key("ship", "o2"), 1),
    ]
    .into_iter()
    .collect();
    for order in ["o1", "o2", "o3"] {
        let _previous = normal.insert(body_key("reserve", order), 1);
    }
    for key in [
        "o1:a", "o1:b", "o1:c", "o2:d", "o2:e", "o3:f", "o3:g", "o3:h",
    ] {
        let _previous = normal.insert(body_key("pack", key), 1);
    }
    normal
}

async fn check_starts_after_crash_without_dbstep(
    url: &str,
    normal: &BTreeMap<invariants::BodyKey, usize>,
    lost_by_label: &LostAttempts,
    may_start_fewer: &BTreeSet<invariants::BodyKey>,
) -> usize {
    let starts: Vec<_> = invariants::ledger_starts(url, None)
        .await
        .into_iter()
        .filter(|start| start.body != "dbstep")
        .collect();
    let mut counted: BTreeMap<invariants::BodyKey, usize> = BTreeMap::new();
    for start in &starts {
        *counted
            .entry((start.body.clone(), start.key.clone()))
            .or_insert(0) += 1;
    }
    let normal: BTreeMap<invariants::BodyKey, usize> = normal
        .iter()
        .filter(|(label, _)| label.0 != "dbstep")
        .map(|(label, count)| (label.clone(), *count))
        .collect();
    let seen_keys: BTreeSet<&invariants::BodyKey> = counted.keys().collect();
    let normal_keys: BTreeSet<&invariants::BodyKey> = normal.keys().collect();
    // guarantee: D04p
    assert_eq!(
        seen_keys, normal_keys,
        "body starts: {counted:?}, expected keys {normal_keys:?}"
    );
    let mut extra = 0;
    for (label, count) in &normal {
        let lost = lost_by_label.get(label).cloned().unwrap_or_default();
        let starts_here: Vec<_> = starts
            .iter()
            .filter(|start| start.body == label.0 && start.key == label.1)
            .collect();
        let attempts: Vec<u32> = starts_here.iter().map(|start| start.attempt).collect();
        let distinct: BTreeSet<u32> = attempts.iter().copied().collect();
        // guarantee: D56p
        assert_eq!(
            distinct.len(),
            attempts.len(),
            "{label:?}: body started twice in one attempt: {starts_here:?}"
        );
        let lowest = if may_start_fewer.contains(label) {
            count - 1
        } else {
            *count
        };
        let found = counted[label];
        // guarantee: W8
        assert!(
            found >= lowest,
            "{label:?}: {found} starts, at least {lowest} expected"
        );
        if found > *count {
            let explained = lost
                .iter()
                .filter(|number| attempts.contains(number))
                .count();
            assert_eq!(
                found - count,
                explained,
                "{label:?}: {found} starts, {} extra without a lost body attempt: starts {starts_here:?}, lost attempts {lost:?}",
                found - count
            );
            extra += found - count;
        }
        for lost_number in &lost {
            if attempts.contains(lost_number) {
                // guarantee: RR1
                assert!(
                    attempts.contains(&(lost_number + 1)),
                    "{label:?}: attempt {lost_number} started its body and was lost, but attempt {} has no body start: {starts_here:?}",
                    lost_number + 1
                );
            }
        }
    }
    extra
}

fn set_database_url(url: &str) {
    // SAFETY: the scenario holds the serial guard, so no other test sets or reads this variable now.
    unsafe { std::env::set_var("DATABASE_URL", url) };
}

async fn live_worker_ids(app: &Client) -> BTreeSet<String> {
    let health = app.ops().health().await.expect("health read");
    health
        .workers
        .iter()
        .filter_map(|entry| match entry {
            WorkerEntry::Reported(facts) if facts.state == perennial::WorkerStateCode::Live => {
                Some(facts.id.to_string())
            }
            WorkerEntry::Reported(_) => None,
            WorkerEntry::WithoutSnapshot { id, state, .. } => {
                (*state == perennial::WorkerStateCode::Live).then(|| id.to_string())
            }
        })
        .collect()
}

async fn order_ref(
    app: &Client,
    root: &program::FulfilBatchRef,
    order_id: &str,
) -> Option<program::FulfilOrderRef> {
    let node = format!("order_{order_id}");
    invariants::step_run_id(app, root, StepAddress::Node(&node))
        .await
        .map(|run| program::fulfil_order_ref(workflow_id(run, &node)))
}

async fn drive(rt: &TestRuntime, root: &program::FulfilBatchRef) -> BatchReport {
    let mut signaled: BTreeSet<String> = BTreeSet::new();
    for _ in 0..DRIVE_ROUNDS {
        rt.run_until_idle(IDLE_STEPS).await.expect("run_until_idle");
        for order in batch().orders {
            if order.damaged_item.is_some() || signaled.contains(&order.order_id) {
                continue;
            }
            let Some(ref_ordered) = order_ref(rt.app(), root, &order.order_id).await else {
                continue;
            };
            let call = APPROVED.with_match_key(
                Approved {
                    approver: APPROVER.to_owned(),
                },
                &order.order_id,
            );
            match rt.app().signal(&ref_ordered, call).await {
                SignalOutcome::Signaled(_) => {}
                other => panic!("signal to {}: {other:?}", order.order_id),
            }
            let _inserted = signaled.insert(order.order_id);
        }
        match rt.app().wait(root, Duration::ZERO).await {
            Ok(WaitAnswer::Completed(report)) => return report,
            Ok(WaitAnswer::StillOpen(_)) => {
                rt.clock()
                    .advance(CLOCK_ADVANCE)
                    .await
                    .expect("clock advance");
            }
            Err(failure) => panic!("the batch wait: {failure}"),
        }
    }
    panic!("the batch is not ended after {DRIVE_ROUNDS} rounds");
}

async fn must_step<W: perennial::WorkflowRef>(
    app: &Client,
    run: &W,
    step: StepAddress<'_>,
    what: &str,
) -> perennial::RunId {
    match invariants::step_run_id(app, run, step).await {
        Some(made) => made,
        None => panic!("{what}: no run"),
    }
}

async fn record<T, V, E>(
    map: &mut BTreeMap<String, Vec<AttemptFacts>>,
    app: &Client,
    label: String,
    run: &perennial::TaskRunRef<T, V, E>,
) {
    let _previous = map.insert(label, invariants::attempts(app, run).await);
}

async fn task_runs_of(
    app: &Client,
    root: &program::FulfilBatchRef,
) -> BTreeMap<String, Vec<AttemptFacts>> {
    let mut runs = BTreeMap::new();
    let price_id = task_id(
        must_step(app, root, StepAddress::Node("price"), "price").await,
        "price",
    );
    record(
        &mut runs,
        app,
        "price:b1".to_owned(),
        &program::price_task_ref(price_id),
    )
    .await;
    let summary_id = task_id(
        must_step(app, root, StepAddress::Node("report"), "summary").await,
        "summary",
    );
    record(
        &mut runs,
        app,
        "summary:b1".to_owned(),
        &program::summary_task_ref(summary_id),
    )
    .await;
    for order in batch().orders {
        let order_id = order.order_id;
        let order_run = match order_ref(app, root, &order_id).await {
            Some(run) => run,
            None => panic!("order {order_id}: no run"),
        };
        let reserve_id = task_id(
            must_step(
                app,
                &order_run,
                StepAddress::Number(1),
                &format!("reserve {order_id}"),
            )
            .await,
            "reserve",
        );
        record(
            &mut runs,
            app,
            format!("reserve:{order_id}"),
            &program::reserve_task_ref(reserve_id),
        )
        .await;
        let graph_id = workflow_id(
            must_step(
                app,
                &order_run,
                StepAddress::Number(3),
                &format!("pack graph {order_id}"),
            )
            .await,
            "pack graph",
        );
        let graph_run = program::pack_order_ref(graph_id);
        for item in &order.items {
            let node = format!("pack_{item}");
            let pack_id = task_id(
                must_step(app, &graph_run, StepAddress::Node(&node), &node).await,
                &node,
            );
            record(
                &mut runs,
                app,
                format!("pack:{order_id}:{item}"),
                &program::pack_task_ref(pack_id),
            )
            .await;
        }
        if order.damaged_item.is_none() {
            let seal_id = task_id(
                must_step(
                    app,
                    &graph_run,
                    StepAddress::Node("seal"),
                    &format!("seal {order_id}"),
                )
                .await,
                "seal",
            );
            record(
                &mut runs,
                app,
                format!("seal:{order_id}"),
                &program::seal_task_ref(seal_id),
            )
            .await;
            let ship_id = task_id(
                must_step(
                    app,
                    &order_run,
                    StepAddress::Number(5),
                    &format!("ship {order_id}"),
                )
                .await,
                "ship",
            );
            record(
                &mut runs,
                app,
                format!("ship:{order_id}"),
                &program::ship_task_ref(ship_id),
            )
            .await;
        }
    }
    runs
}

enum WfRun {
    Root(program::FulfilBatchRef),
    Durable(program::FulfilOrderRef),
    Graph(PackOrderRef),
}

impl WfRun {
    async fn history(&self, app: &Client) -> Vec<perennial::HistoryRow> {
        match self {
            WfRun::Root(run) => invariants::history(app, run).await,
            WfRun::Durable(run) => invariants::history(app, run).await,
            WfRun::Graph(run) => invariants::history(app, run).await,
        }
    }
}

async fn workflow_runs_of(app: &Client, root: &program::FulfilBatchRef) -> Vec<WfRun> {
    let mut runs = vec![WfRun::Root(root.clone())];
    for order in batch().orders {
        let order_run = match order_ref(app, root, &order.order_id).await {
            Some(run) => run,
            None => panic!("order {}: no run", order.order_id),
        };
        let graph_id = workflow_id(
            must_step(app, &order_run, StepAddress::Number(3), "pack graph").await,
            "pack graph",
        );
        let graph_run = program::pack_order_ref(graph_id);
        runs.push(WfRun::Graph(graph_run));
        runs.push(WfRun::Durable(order_run));
    }
    runs
}

async fn db_rows(url: &str) -> BTreeMap<String, i64> {
    let connection = ledger::connect(url).await.expect("connect for db rows");
    let rows = connection
        .query(
            "SELECT key, count(*) FROM public.e2e_db_rows GROUP BY key",
            &[],
        )
        .await
        .expect("read db rows");
    let mut counted = BTreeMap::new();
    for row in rows {
        let key: String = row.get(0);
        let count: i64 = row.get(1);
        let _previous = counted.insert(key, count);
    }
    counted
}

fn count_lost_attempts(
    runs: &BTreeMap<String, Vec<AttemptFacts>>,
    expected_code: BuiltInCode,
    expected_ended_by: EndedBy,
) -> (usize, LostAttempts) {
    let mut lost = 0;
    let mut lost_by_label: LostAttempts = BTreeMap::new();
    for (label, facts) in runs {
        assert!(
            facts
                .iter()
                .all(|attempt| matches!(attempt, AttemptFacts::Ended(_))),
            "{label}: {facts:?}"
        );
        for attempt in &facts[..facts.len() - 1] {
            let AttemptFacts::Ended(ended) = attempt else {
                unreachable!("checked above")
            };
            match &ended.end {
                AttemptEnd::Failed { .. } => {
                    assert_eq!(
                        label,
                        "price:b1",
                        "{label}: attempt {} failed before the last",
                        attempt.number()
                    );
                    assert_eq!(attempt.number(), 1);
                }
                AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                    assert_eq!(
                        *code,
                        perennial::AttemptEndCode::BuiltIn(expected_code),
                        "{label}: {attempt}"
                    );
                    assert_eq!(*ended_by, expected_ended_by, "{label}: {attempt}");
                    lost += 1;
                    let (body, key) = label.split_once(':').expect("a label with a body and key");
                    let _inserted = lost_by_label
                        .entry(body_key(body, key))
                        .or_default()
                        .insert(attempt.number());
                }
                other => panic!("{label}: {other:?}"),
            }
        }
        let last = facts.last().expect("at least one attempt");
        let AttemptFacts::Ended(ended) = last else {
            panic!("{label}: last attempt is not ended: {last}")
        };
        if label == "pack:o3:g" {
            assert!(
                matches!(ended.end, AttemptEnd::Failed { .. }),
                "{label}: {last}"
            );
        } else {
            assert!(
                matches!(ended.end, AttemptEnd::Completed { .. }),
                "{label}: {last}"
            );
        }
    }
    (lost, lost_by_label)
}

async fn run_point(point: CrashPoint) {
    let scenario = Scenario::start("unused", "flt07")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    {
        let connection = ledger::connect(&url).await.expect("connect for schema");
        connection
            .batch_execute(DB_ROWS_SCHEMA)
            .await
            .expect("the db rows schema");
    }
    set_database_url(&url);
    let PointInProgram::Reached(effect) = point_in_program(point) else {
        panic!("the program does not reach {}", point_name(point));
    };
    let point_text = point_name(point);
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        program::definitions(),
        TestSettings::new(url.clone()),
        async |rt| -> Result<(), TestRuntimeReason> {
            let app = rt.app();
            let workers_before = live_worker_ids(app).await;
            rt.crash_at(point);
            let root = match app.start(program::fulfil_batch_call(batch())).await {
                StartOutcome::Started(started) => {
                    assert!(!effect.start_reply_lost, "{point_text}: the reply of the start was not lost: {started:?}");
                    started.run
                }
                StartOutcome::MaybeStarted(lost) => {
                    assert!(effect.start_reply_lost, "{point_text}: the reply of the start was lost: {lost:?}");
                    lost.run
                }
                other => panic!("{point_text}: start answered {other:?}"),
            };
            let end = drive(rt, &root).await;
            let workers_after = live_worker_ids(app).await;
            let expected = expected_report();
            assert_eq!(end, expected, "{point_text}: the report");
            let expected_text = completed_text(&expected);
            invariants::check_workflow_end(app, &root, RunEndKind::Completed, &expected_text).await;
            for order_id in ["o1", "o2"] {
                let order_run = order_ref(app, &root, order_id).await.expect("order run");
                let expected_ship = Shipment {
                    order_id: order_id.to_owned(),
                    approver: APPROVER.to_owned(),
                };
                invariants::check_workflow_end(
                    app,
                    &order_run,
                    RunEndKind::Completed,
                    &completed_text(&expected_ship),
                )
                .await;
            }
            let o3 = order_ref(app, &root, "o3").await.expect("o3 run");
            let failed = failed_text(&OrderError::PackFailed {
                order_id: "o3".to_owned(),
            });
            invariants::check_workflow_end(app, &o3, RunEndKind::Failed, &failed).await;

            let replaced = live_worker_ids(app).await != workers_before;
            assert_eq!(replaced, effect.worker_replaced, "{point_text}: worker replaced {replaced}");

            let runs = task_runs_of(app, &root).await;
            let expected_loss_code = if effect.worker_replaced {
                BuiltInCode::AttemptLostWithWorker
            } else {
                BuiltInCode::AttemptCrashedItsChildProcess
            };
            let expected_ended_by = if effect.worker_replaced {
                EndedBy::Recovery
            } else {
                EndedBy::Worker
            };
            let (lost, lost_by_label) =
                count_lost_attempts(&runs, expected_loss_code, expected_ended_by);
            assert_eq!(lost, effect.lost_attempts, "{point_text}: {lost} lost attempts");

            let repeats = invariants::check_effects_once_after_crash(
                &url,
                &expected_effects(),
                &lost_by_label,
            )
            .await;
            let may_start_fewer: BTreeSet<invariants::BodyKey> =
                [body_key("price", "b1")].into_iter().collect();
            let task_extra = check_starts_after_crash_without_dbstep(
                &url,
                &normal_starts(),
                &lost_by_label,
                &may_start_fewer,
            )
            .await;
            let db_starts: Vec<_> = invariants::ledger_starts(&url, Some("dbstep"))
                .await
                .into_iter()
                .collect();
            let mut db_counts: BTreeMap<String, usize> = BTreeMap::new();
            for start in &db_starts {
                *db_counts.entry(start.key.clone()).or_insert(0) += 1;
            }
            for order_id in ["o1", "o2", "o3"] {
                assert!(
                    db_counts.get(order_id).copied().unwrap_or(0) >= 1,
                    "{point_text}: database step body of {order_id} never started: {db_starts:?}"
                );
            }
            let db_extra: usize = db_counts.values().map(|count| count.saturating_sub(1)).sum();
            assert_eq!(db_extra, effect.extra_database_steps, "{point_text}: {db_extra} extra database step starts");
            let extra = task_extra + db_extra;
            assert!(repeats <= extra, "{repeats} repeated effects but {extra} extra body starts");
            assert!(extra - db_extra <= lost, "{extra} extra task starts but {lost} lost attempts");

            for (label, facts) in &runs {
                for attempt in &facts[..facts.len() - 1] {
                    let AttemptFacts::Ended(ended) = attempt else {
                        continue;
                    };
                    if matches!(ended.end, AttemptEnd::Failed { .. }) {
                        continue;
                    }
                    let worker = ended.worker.to_string();
                    if effect.worker_replaced {
                        assert!(
                            workers_before.contains(&worker) && !workers_after.contains(&worker),
                            "{point_text}: {label} lost on worker {worker}, before {workers_before:?}, after {workers_after:?}"
                        );
                    } else {
                        assert!(
                            workers_after.contains(&worker),
                            "{point_text}: {label} lost on worker {worker}, live {workers_after:?}"
                        );
                    }
                }
            }

            let starts = invariants::ledger_starts(&url, None).await;
            for (label, facts) in &runs {
                let (body, key) = label.split_once(':').expect("a label");
                let label_key = body_key(body, key);
                let attempt_numbers: BTreeSet<u32> =
                    facts.iter().map(AttemptFacts::number).collect();
                let starts_here: Vec<_> = starts
                    .iter()
                    .filter(|start| start.body == body && start.key == key)
                    .collect();
                let start_attempts: BTreeSet<u32> =
                    starts_here.iter().map(|start| start.attempt).collect();
                assert_eq!(
                    start_attempts.len(),
                    starts_here.len(),
                    "{point_text}: {label} started twice in one attempt: {starts_here:?}"
                );
                assert!(
                    starts_here.iter().all(|start| attempt_numbers.contains(&start.attempt)),
                    "{point_text}: {label} start attempt not in attempts: {starts_here:?}"
                );
                let empty = BTreeSet::new();
                let lost_numbers = lost_by_label.get(&label_key).unwrap_or(&empty);
                for lost_number in lost_numbers {
                    if starts_here.iter().any(|start| start.attempt == *lost_number) {
                        assert!(
                            starts_here
                                .iter()
                                .any(|start| start.attempt == *lost_number + 1),
                            "{point_text}: {label} attempt {lost_number} started its body and was lost, but attempt {} has no body start: {starts_here:?}",
                            lost_number + 1
                        );
                    }
                }
                let normal = normal_starts();
                let normal_count = match normal.get(&label_key) {
                    Some(count) => *count,
                    None => panic!("{point_text}: {label} has no normal start count"),
                };
                if starts_here.len() < normal_count {
                    assert!(
                        may_start_fewer.contains(&label_key) && starts_here.len() == normal_count - 1,
                        "{point_text}: {label} started {}, expected {normal_count}: {starts_here:?}",
                        starts_here.len()
                    );
                    assert_eq!(
                        start_attempts,
                        [2_u32].into_iter().collect::<BTreeSet<_>>(),
                        "{point_text}: {label} missing start is attempt 1: {starts_here:?}"
                    );
                } else if starts_here.len() > normal_count {
                    let explained = lost_numbers
                        .iter()
                        .filter(|number| {
                            starts_here
                                .iter()
                                .any(|start| start.attempt == **number)
                        })
                        .count();
                    assert_eq!(
                        starts_here.len() - normal_count,
                        explained,
                        "{point_text}: {label} has {} extra starts without a lost body attempt: {starts_here:?}, lost {lost_numbers:?}",
                        starts_here.len() - normal_count
                    );
                }
            }
            let effects = ledger::effects(&url).await.expect("effects read");
            let first_effects: BTreeMap<(String, String), _> = effects
                .iter()
                .map(|effect| ((effect.effect.clone(), effect.key.clone()), effect.clone()))
                .collect();
            for repeat in ledger::repeats(&url).await.expect("repeats read") {
                let label_key = body_key(&repeat.effect, &repeat.key);
                let lost_numbers = lost_by_label.get(&label_key);
                assert!(
                    lost_numbers
                        .map(|numbers| numbers.contains(&(repeat.attempt - 1)))
                        .unwrap_or(false),
                    "{point_text}: repeat of {}:{} in attempt {} does not repeat a lost attempt",
                    repeat.effect,
                    repeat.key,
                    repeat.attempt
                );
                let original = match first_effects.get(&(repeat.effect.clone(), repeat.key.clone())) {
                    Some(original) => original,
                    None => panic!("{point_text}: a repeat with no first apply"),
                };
                assert_eq!(
                    original.attempt,
                    repeat.attempt - 1,
                    "{point_text}: repeat of {}:{} in attempt {}, first apply in attempt {}",
                    repeat.effect,
                    repeat.key,
                    repeat.attempt,
                    original.attempt
                );
            }

            let mut lost_wake_ups = 0;
            // The wake-ups whose child process died on a worker that lives on.
            let mut crashed_wake_ups = 0;
            for run in workflow_runs_of(app, &root).await {
                for row in run.history(app).await {
                    if let WorkflowRunEvent::WakeUpEnded {
                        ended_how,
                        worker,
                        began_at,
                        ended_at,
                        ..
                    } = row.event
                    {
                        if !invariants::is_wake_up_loss(ended_how) {
                            continue;
                        }
                        let worker_text = worker.to_string();
                        if point == CrashPoint::ChildProcessDiesInWakeUp {
                            assert_eq!(
                                ended_how,
                                WakeUpEndCode::CrashedAloneInFreshChildProcess,
                                "{point_text}: a wake-up ended {ended_how:?}"
                            );
                            assert!(
                                workers_after.contains(&worker_text),
                                "{point_text}: the worker {worker} of the dead child lives on, after {workers_after:?}"
                            );
                            crashed_wake_ups += 1;
                            continue;
                        }
                        assert_eq!(
                            ended_how,
                            WakeUpEndCode::WorkerLost,
                            "{point_text}: a wake-up ended {ended_how:?}"
                        );
                        assert!(
                            workers_before.contains(&worker_text)
                                && !workers_after.contains(&worker_text),
                            "{point_text}: wake-up lost on {worker}, before {workers_before:?}, after {workers_after:?}"
                        );
                        assert!(began_at <= ended_at, "{point_text}: wake-up ended before it began");
                        lost_wake_ups += 1;
                    }
                }
            }
            assert_eq!(lost_wake_ups, effect.lost_wake_ups, "{point_text}: {lost_wake_ups} lost wake-ups");
            let dead_children = i32::from(point == CrashPoint::ChildProcessDiesInWakeUp);
            assert_eq!(crashed_wake_ups, dead_children, "{point_text}: {crashed_wake_ups} crashed wake-ups");

            let rows = db_rows(&url).await;
            let expected_rows: BTreeMap<String, i64> = [
                ("o1".to_owned(), 1),
                ("o2".to_owned(), 1),
                ("o3".to_owned(), 1),
            ]
            .into_iter()
            .collect();
            assert_eq!(rows, expected_rows, "{point_text}: db rows");

            for order_id in ["o1", "o2", "o3"] {
                let order_run = order_ref(app, &root, order_id).await.expect("order run");
                let events = invariants::history(app, &order_run).await;
                let accepted = events
                    .iter()
                    .filter(|row| matches!(row.event, WorkflowRunEvent::SignalAccepted { .. }))
                    .count();
                let consumed = events
                    .iter()
                    .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
                    .count();
                let expected = if order_id == "o3" { (0, 0) } else { (1, 1) };
                assert_eq!(
                    (accepted, consumed),
                    expected,
                    "{point_text}: signals of {order_id}"
                );
            }
            invariants::check_no_stuck_run(app).await;
            Ok(())
        },
    )
    .await;
    if let Err(error) = scope {
        panic!("the test runtime: {error:?}");
    }
    scenario.finish().expect("the scenario finishes clean");
}

macro_rules! point_test {
    ($name:ident, $point:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            run_point($point).await;
        }
    };
}

point_test!(flt_07_after_send_commit, CrashPoint::AfterSendCommit);
point_test!(flt_07_after_claim_commit, CrashPoint::AfterClaimCommit);
point_test!(flt_07_after_begin_commit, CrashPoint::AfterBeginCommit);
point_test!(
    flt_07_child_process_dies_in_body,
    CrashPoint::ChildProcessDiesInBody
);
point_test!(flt_07_before_end_commit, CrashPoint::BeforeEndCommit);
point_test!(flt_07_after_end_commit, CrashPoint::AfterEndCommit);
point_test!(
    flt_07_after_wake_up_claim_commit,
    CrashPoint::AfterWakeUpClaimCommit
);
point_test!(
    flt_07_after_wake_up_begin_commit,
    CrashPoint::AfterWakeUpBeginCommit
);
point_test!(
    flt_07_child_process_dies_in_wake_up,
    CrashPoint::ChildProcessDiesInWakeUp
);
point_test!(
    flt_07_before_wake_up_slice_commit,
    CrashPoint::BeforeWakeUpSliceCommit
);
point_test!(
    flt_07_after_wake_up_slice_commit,
    CrashPoint::AfterWakeUpSliceCommit
);
point_test!(
    flt_07_after_frontier_commit,
    CrashPoint::AfterFrontierCommit
);
point_test!(
    flt_07_before_database_step_commit,
    CrashPoint::BeforeDatabaseStepCommit
);
point_test!(
    flt_07_after_run_end_before_notice,
    CrashPoint::AfterRunEndBeforeNotice
);
