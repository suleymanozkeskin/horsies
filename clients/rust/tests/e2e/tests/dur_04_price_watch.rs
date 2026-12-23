//! Scenario DUR-04 (durable): recorded values, published values and change waits survive a crash; an oversized
//! published value quarantines.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptFacts, BuiltInCode, CommandOutcome, EndedBy, NodeEndFailure, NodeEndReason,
    Origin, PublishedAnswer, PublishedWaitAnswer, QuarantineReason, RunEndKind, RunningSteps,
    StartOutcome, StepError, StepFacts, StepKind, WorkflowRunEvent, WorkflowRunStatus,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{wait_for_end, wait_for_open_step};
use horsies_e2e::invariants::{self, StepAddress, body_key, completed_text, effect_set, task_id};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use horsies_e2e::mix;
use horsies_e2e::programs::price_watch::{
    self as program, BULK, PERSIST_GATE, PeerOut, PersistIn, Persisted, QUOTE, QUOTE_COUNT,
    STORED_VALUE_LIMIT_BYTES, WATCH, WatchIn, args_key, band_key, quote_gate,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const SKU: &str = "s1";
const OVERSIZE_SKU: &str = "big";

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
    let progress = match app.wait_published(&run, WATCH, Duration::ZERO).await {
        Ok(PublishedWaitAnswer::Seen(seen)) if seen.value == 1 => seen,
        other => panic!("the first published progress: {other:?}"),
    };
    for number in 2..=QUOTE_COUNT {
        // The wait is open before its quote comes: a later wake-up ends it, and replays the body from its first line.
        wait_for_open_step(
            &app,
            &run,
            StepKind::WaitForFirst,
            &format!("the wait for quote {number} open"),
        )
        .await;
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

    // The wake-ups that ended the waits for quotes 2 and 3 replayed the record and the publish of the first wake-up. The
    // body stands in persist, before its second publish.
    let ended_wake_ups = invariants::history(&app, &run)
        .await
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::WakeUpEnded { .. }))
        .count();
    assert!(
        ended_wake_ups >= 2,
        "{ended_wake_ups} wake-ups ended before persist"
    );
    let band_calls = ledger::body_starts(&url, Some("band"))
        .await
        .expect("read the calls of the recorded function");
    // guarantee: D29p
    assert_eq!(
        band_calls.len(),
        1,
        "a replay called the recorded function: {band_calls:?}"
    );
    let after_replays = app
        .wait_published_after(&run, WATCH, &progress.token, Duration::ZERO)
        .await;
    // guarantee: D28p
    assert!(
        matches!(after_replays, Ok(PublishedWaitAnswer::NoNewValueYet { .. })),
        "a replay published again: {after_replays:?}"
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
            // guarantee: P8-5
            assert_eq!(watch.sku, SKU);
            // guarantee: D29p
            // guarantee: R17p
            assert_eq!(band_key(SKU, watch.band), band_calls[0].key, "{watch:?}");
            // guarantee: T03p
            assert_eq!(watch.quotes, (1..=QUOTE_COUNT).collect::<Vec<_>>());
            // guarantee: D30p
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

    // effects_once, bodies_bounded: persist started twice (one try lost), each try with the same recorded values; the
    // recorded function ran once, over the replay in the process of the new worker too.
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
    let _previous = expected_starts.insert(body_key("band", &band_key(SKU, watch.band)), 1);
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
        (
            StepKind::WaitForFirst,
            usize::try_from(QUOTE_COUNT + 2).expect("count"),
        ),
        (StepKind::Start, 1),
        (StepKind::InlineTask, 2),
    ]);
    assert_eq!(kinds, expected_kinds, "{kinds:?}");
    match app.published(&run, WATCH).await {
        Ok(PublishedAnswer::Published(value)) => assert_eq!(value, 2),
        other => panic!("published WATCH: {other:?}"),
    }
    let last_progress = match app
        .wait_published_after(&run, WATCH, &progress.token, Duration::ZERO)
        .await
    {
        Ok(PublishedWaitAnswer::Seen(seen)) => seen,
        other => panic!("the last published progress: {other:?}"),
    };
    // guarantee: D28p
    assert_eq!(
        (last_progress.value, last_progress.skipped),
        (2, 0),
        "the second publish of the body is not the next one after the first: {last_progress:?}"
    );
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
        Some(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason {
            NodeEndReason::SystemFailure(failure) => assert_eq!(
                failure.code,
                NodeEndFailure::AttemptLostWithWorker,
                "lost persist failure: {failure:?}"
            ),
            other => panic!("lost persist reason: {other:?}"),
        },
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
                AttemptEnd::EndedByHorsies { code, ended_by, .. } => {
                    assert_eq!(
                        *code,
                        horsies::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker)
                    );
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
                WorkflowRunStatus::Quarantined(quarantined) => Some(quarantined.quarantine.clone()),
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

scenario_per_mode!(
    scenario_oversize_check,
    [
        Isolated => dur_04_oversized_publish_quarantines_isolated,
        SharedAsync => dur_04_oversized_publish_quarantines_shared_async,
    ]
);
