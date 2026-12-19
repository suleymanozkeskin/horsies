//! Scenario DUR-04 (durable): recorded values, published values and change waits survive a crash; an oversized
//! published value quarantines.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptFacts, BuiltInCode, CommandOutcome, EndedBy, NodeEndFailure, NodeEndReason,
    Origin, PublishedAnswer, QuarantineReason, RunEndKind, RunningSteps, StartOutcome, StepError,
    StepFacts, StepKind, WorkflowRunEvent, WorkflowRunStatus,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, StepAddress, body_key, completed_text, effect_set, task_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::mix;
use horsies_e2e::programs::price_watch::{
    self as program, args_key, quote_gate, PeerOut, PersistIn, Persisted, WatchIn, BAND_BASE, BULK,
    PERSIST_GATE, QUOTE, QUOTE_COUNT, STORED_VALUE_LIMIT_BYTES, WATCH,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::{scenario_per_mode, scenario_per_mode_ignored};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const SKU: &str = "s1";
const OVERSIZE_SKU: &str = "big";
const EXPECTED_BAND: u32 = BAND_BASE + 2;

async fn ended_steps_of_kind<W: horsies::WorkflowRef>(
    app: &horsies::Client,
    run: &W,
    kind: StepKind,
) -> usize {
    invariants::steps(app, run)
        .await
        .iter()
        .filter(|step| matches!(step, StepFacts::Ended(ended) if ended.kind == kind))
        .count()
}

async fn kinds_of_steps<W: horsies::WorkflowRef>(
    app: &horsies::Client,
    run: &W,
) -> HashMap<StepKind, usize> {
    let mut counted = HashMap::new();
    for step in invariants::steps(app, run).await {
        *counted.entry(step.kind()).or_insert(0) += 1;
    }
    counted
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur04")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::PriceWatch, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;

    let started = when_range_open(async || {
        app.start(program::price_watch_call(
            mode,
            WatchIn {
                sku: SKU.to_owned(),
                oversize: false,
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of price_watch: {other:?}"),
    };

    // The feed publishes quote 1 at once; quotes 2 and 3 follow their gates, one change wait each.
    let waits_ended = async |count: usize| {
        (ended_steps_of_kind(&app, &run, StepKind::WaitForFirst).await >= count).then_some(())
    };
    wait_until(
        async || waits_ended(1).await,
        STEP_BOUND,
        "the wait for quote 1 ended",
    )
    .await;
    for number in 2..=QUOTE_COUNT {
        ledger::open_gate(&url, &quote_gate(number))
            .await
            .expect("a quote gate opens");
        let wanted = usize::try_from(number).expect("the count fits usize");
        wait_until(
            async || waits_ended(wanted).await,
            STEP_BOUND,
            &format!("the wait for quote {number} ended"),
        )
        .await;
    }

    // The peer's state and end waits end after its 2 s sleep; persist then stands at its gate.
    let persist_stands = async || {
        let starts = ledger::body_starts(&url, Some("persist"))
            .await
            .expect("read the persist starts");
        (!starts.is_empty()).then_some(starts)
    };
    let first_try = wait_until(
        persist_stands,
        STEP_BOUND + Duration::from_secs(10),
        "persist standing at its gate",
    )
    .await;
    assert_eq!(first_try.len(), 1, "{first_try:?}");
    let mut first_pids = scenario
        .workers
        .get(first)
        .descendants()
        .expect("the children of the first worker");
    let _inserted = first_pids.insert(first_pid);
    assert!(
        first_pids.contains(&first_try[0].pid),
        "persist pid {} is not in {first_pids:?}",
        first_try[0].pid
    );
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_worker = live_worker_id(&app, scenario.workers.pid(second)).await;
    ledger::open_gate(&url, PERSIST_GATE)
        .await
        .expect("the persist gate opens");

    let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
    let watch = match end {
        Ok(watch) => {
            assert_eq!(watch.sku, SKU);
            assert_eq!(watch.band, EXPECTED_BAND);
            assert_eq!(watch.quotes, (1..=QUOTE_COUNT).collect::<Vec<_>>());
            assert_eq!(
                watch.peer,
                PeerOut {
                    sku: SKU.to_owned()
                }
            );
            watch
        }
        Err(failure) => panic!("price_watch end: {failure}"),
    };
    let received = PersistIn {
        sku: SKU.to_owned(),
        t0: watch.t0,
        id: watch.id.clone(),
        band: watch.band,
    };
    let state = match app.state(&run).await {
        Ok(state) => state,
        Err(reason) => panic!("state of price_watch: {reason}"),
    };
    let history = invariants::history(&app, &run).await;
    let end_at = mix::end_event_time(&history);
    assert!(
        state.started_at <= watch.t0,
        "started_at {} is after t0 {}",
        state.started_at,
        watch.t0
    );
    assert!(
        watch.t0 <= end_at,
        "t0 {} is after the end {end_at}",
        watch.t0
    );

    // outcome_everywhere.
    let expected_text = completed_text(&watch);
    invariants::check_workflow_end(&app, &run, RunEndKind::Completed, &expected_text).await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    assert_eq!(
        invariants::read_text(&fresh, &run).await,
        expected_text,
        "a fresh app read another outcome"
    );
    fresh.close().await;

    // effects_once, bodies_bounded: persist started twice (one try lost), each try with the same recorded values.
    let quote_keys: Vec<String> = (1..=QUOTE_COUNT)
        .map(|number| format!("{SKU}-{number}"))
        .collect();
    let quote_refs: Vec<&str> = quote_keys.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[("persist", &[SKU]), ("quotes", &quote_refs)]),
    )
    .await;
    let mut expected_starts = BTreeMap::new();
    let _previous = expected_starts.insert(body_key("persist", SKU), 2);
    let _previous = expected_starts.insert(body_key("persist_args", &args_key(&received)), 2);
    for key in &quote_keys {
        let _previous = expected_starts.insert(body_key("quotes", key), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;

    // history_matches_effects: the steps in program order and the published values.
    let steps = invariants::steps(&app, &run).await;
    let kinds = kinds_of_steps(&app, &run).await;
    let expected_kinds: HashMap<StepKind, usize> = HashMap::from([
        (StepKind::RecordedValue, 3),
        (StepKind::PublishedValue, 2),
        (StepKind::Send, 1),
        (StepKind::WaitForFirst, usize::try_from(QUOTE_COUNT + 2).expect("count")),
        (StepKind::Start, 1),
        (StepKind::InlineTask, 2),
    ]);
    assert_eq!(kinds, expected_kinds, "{kinds:?}");
    match app.published(&run, WATCH).await {
        Ok(PublishedAnswer::Published(value)) => assert_eq!(value, 2),
        other => panic!("published WATCH: {other:?}"),
    }
    let inline_numbers: Vec<u32> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::InlineTask)
        .map(StepFacts::number)
        .collect();
    assert_eq!(inline_numbers.len(), 2, "{inline_numbers:?}");
    let lost_number = inline_numbers[0];
    let done_number = inline_numbers[1];
    let lost_step = match app
        .step(&run, lost_number, program::persist_definition())
        .await
    {
        Ok(step) => step,
        Err(reason) => panic!("lost persist step {lost_number}: {reason}"),
    };
    match lost_step.outcome {
        Some(Err(StepError::NotCompleted(not_completed))) => {
            match not_completed.reason {
                NodeEndReason::SystemFailure(failure) => assert_eq!(
                    failure.code,
                    NodeEndFailure::AttemptLostWithWorker,
                    "lost persist failure: {failure:?}"
                ),
                other => panic!("lost persist reason: {other:?}"),
            }
        }
        other => panic!("lost persist outcome: {other:?}"),
    }
    let done_step = match app
        .step(&run, done_number, program::persist_definition())
        .await
    {
        Ok(step) => step,
        Err(reason) => panic!("done persist step {done_number}: {reason}"),
    };
    assert!(
        matches!(
            done_step.outcome,
            Some(Ok(ref persisted)) if *persisted == Persisted { sku: SKU.to_owned() }
        ),
        "done persist outcome: {:?}",
        done_step.outcome
    );
    let feed_steps: Vec<u32> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::Send)
        .map(StepFacts::number)
        .collect();
    assert_eq!(feed_steps.len(), 1, "{feed_steps:?}");
    let feed_step = match app
        .step(&run, feed_steps[0], program::quote_feed_definition())
        .await
    {
        Ok(step) => step,
        Err(reason) => panic!("quote feed send step: {reason}"),
    };
    let feed_run = invariants::step_run_id(&app, &run, StepAddress::Number(feed_steps[0]))
        .await
        .unwrap_or_else(|| panic!("the send step made no run: {:?}", feed_step.facts));
    let feed = program::quote_feed_ref(task_id(feed_run, "quote feed"));
    match app.published(&feed, QUOTE).await {
        Ok(PublishedAnswer::Published(value)) => assert_eq!(value, QUOTE_COUNT),
        other => panic!("published QUOTE of the feed: {other:?}"),
    }

    // crash_traceable: the lost try names the killed worker; no wake-up end names another worker as lost.
    let lost_run = invariants::step_run_id(&app, &run, StepAddress::Number(lost_number))
        .await
        .unwrap_or_else(|| panic!("lost persist step made no run"));
    let lost_ref = program::persist_ref(task_id(lost_run, "lost persist"));
    let lost_attempts = invariants::attempts(&app, &lost_ref).await;
    assert_eq!(lost_attempts.len(), 1, "{lost_attempts:?}");
    match &lost_attempts[0] {
        AttemptFacts::Ended(ended) => {
            assert_eq!(ended.worker, killed_worker, "{ended:?}");
            match &ended.end {
                AttemptEnd::EndedByHorsies {
                    code, ended_by, ..
                } => {
                    assert_eq!(*code, BuiltInCode::AttemptLostWithWorker);
                    assert_eq!(*ended_by, EndedBy::Recovery);
                }
                other => panic!("lost persist end: {other:?}"),
            }
        }
        other => panic!("lost persist attempt: {other}"),
    }
    let done_run = invariants::step_run_id(&app, &run, StepAddress::Number(done_number))
        .await
        .unwrap_or_else(|| panic!("done persist step made no run"));
    let done_ref = program::persist_ref(task_id(done_run, "done persist"));
    let done_attempts = invariants::attempts(&app, &done_ref).await;
    assert_eq!(done_attempts.len(), 1, "{done_attempts:?}");
    match &done_attempts[0] {
        AttemptFacts::Ended(ended) => assert!(
            matches!(ended.end, AttemptEnd::Completed { .. }),
            "done persist end: {:?}",
            ended.end
        ),
        other => panic!("done persist attempt: {other}"),
    }
    let _lost_wake_ups = invariants::check_lost_wake_ups(&app, &run, &killed_worker).await;

    // No quarantine: the replay after the crash read the recorded values and the recorded waits.
    assert!(
        !history
            .iter()
            .any(|row| matches!(row.event, WorkflowRunEvent::Quarantined { .. })),
        "the run was quarantined"
    );
    invariants::check_origin(&app, &run, &Origin::SentByCaller).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn scenario_oversize(mode: Mode) -> String {
    let mut scenario = Scenario::start(WORKER, "dur04big")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::PriceWatch, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, first_pid).await;

    // The oversize run: the published value is over the stored-value limit, so the run is quarantined.
    let big = when_range_open(async || {
        app.start(program::price_watch_call(
            mode,
            WatchIn {
                sku: OVERSIZE_SKU.to_owned(),
                oversize: true,
            },
        ))
        .await
    })
    .await;
    let big_run = match big {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the oversize run: {other:?}"),
    };
    let quarantine = wait_until(
        async || match app.state(&big_run).await {
            Ok(state) => match state.state {
                WorkflowRunStatus::Quarantined(quarantined) => {
                    Some(quarantined.quarantine.clone())
                }
                _ => None,
            },
            Err(reason) => panic!("state of the oversize run: {reason}"),
        },
        STEP_BOUND,
        "the oversize run quarantined",
    )
    .await;
    match app.published(&big_run, BULK).await {
        Ok(PublishedAnswer::NotPublishedYet) => {}
        other => panic!("the oversize value was published: {other:?}"),
    }
    match app.published(&big_run, WATCH).await {
        Ok(PublishedAnswer::Published(value)) => assert_eq!(value, 1),
        other => panic!("published WATCH of the oversize run: {other:?}"),
    }
    assert_eq!(
        quarantine.reason,
        QuarantineReason::WorkflowCodeRaised,
        "{quarantine:?}"
    );
    match app
        .cancel(&big_run, RunningSteps::StopRunningSteps, "scenario end")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("the cancel of the oversize run: {other:?}"),
    }
    let gone = wait_for_end(&app, &big_run, STEP_BOUND).await;
    match gone {
        Err(horsies::WaitError::NotCompleted(not_completed)) => match not_completed.reason {
            horsies::DurableRunEndReason::Cancelled(_) => {}
            other => panic!("the oversize run reason: {other:?}"),
        },
        other => panic!("the oversize run did not end cancelled: {other:?}"),
    }
    let waited_text = invariants::read_text(&app, &big_run).await;
    invariants::check_workflow_end(&app, &big_run, RunEndKind::Cancelled, &waited_text).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
    quarantine.detail
}

async fn scenario_oversize_check(mode: Mode) {
    let detail = scenario_oversize(mode).await;
    assert!(
        detail.contains("VALUE_TOO_LARGE")
            && detail.contains(&format!("limit of {STORED_VALUE_LIMIT_BYTES} bytes")),
        "{detail}"
    );
}

scenario_per_mode!(
    scenario,
    [
        Isolated => dur_04_recorded_time_ids_values_and_change_waits_survive_a_crash_isolated,
        SharedAsync => dur_04_recorded_time_ids_values_and_change_waits_survive_a_crash_shared_async,
    ]
);

scenario_per_mode_ignored!(
    scenario_oversize_check,
    ignore = "Rust client publish defect panics with a non-text payload: the quarantine detail says `panic payload is not text` and omits VALUE_TOO_LARGE and the stored-value limit (Python detail names both)",
    [
        Isolated => dur_04_oversized_publish_quarantines_isolated,
        SharedAsync => dur_04_oversized_publish_quarantines_shared_async,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_defect_the_oversize_publish_quarantine_detail_is_not_text() {
    let detail = scenario_oversize(Mode::Isolated).await;
    assert!(
        detail.contains("panic payload is not text"),
        "the quarantine detail of an oversize publish names the cause now: {detail}"
    );
    assert!(
        !detail.contains("VALUE_TOO_LARGE"),
        "the quarantine detail names VALUE_TOO_LARGE now: {detail}"
    );
}
