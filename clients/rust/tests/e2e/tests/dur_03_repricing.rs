//! Scenario DUR-03 (durable): bulk re-pricing under a per-creating-run limit, through the kill of a worker.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{DateTime, Utc};
use perennial::{
    AttemptFacts, LimitKey, LimitRole, Origin, PageRequest, RunEndKind, RunId, StartOutcome,
    StepError, StepFacts, StepKind, StepStateCode, WorkerId, WorkflowRunEvent,
    sets::{NodeEndCancel, NodeEndReason},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{
    self, PAGE_SIZE, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::programs::repricing::{
    self as program, GATED_SKUS, LIMIT_MAX_OPEN, LIMIT_NAME, PRICE_GATE, PROBE_REGIONS,
    PROBES_NEEDED, Price, Probe, RepriceIn, Repriced, SKU_COUNT,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

fn max_overlap(intervals: &[(DateTime<Utc>, DateTime<Utc>)]) -> usize {
    let mut points: Vec<(DateTime<Utc>, i32)> = Vec::with_capacity(intervals.len() * 2);
    for (begin, end) in intervals {
        points.push((*begin, 1));
        points.push((*end, -1));
    }
    points.sort_by_key(|(at, change)| (*at, *change));
    let mut held: i32 = 0;
    let mut most: i32 = 0;
    for (_, change) in points {
        held += change;
        most = most.max(held);
    }
    usize::try_from(most).expect("a count of open runs")
}

async fn price_starts(url: &str, body: &str) -> Vec<ledger::BodyStart> {
    match ledger::body_starts(url, Some(body)).await {
        Ok(starts) => starts,
        Err(error) => panic!("read the body starts of {body}: {error}"),
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Repricing, mode);
    let handles = [
        (
            "w1",
            scenario
                .workers
                .start(selection, "w1", &[])
                .expect("the first worker starts"),
        ),
        (
            "w2",
            scenario
                .workers
                .start(selection, "w2", &[])
                .expect("the second worker starts"),
        ),
    ];
    let app = producer(program::definitions(mode), &url).expect("the app");
    let mut worker_ids: BTreeMap<&str, WorkerId> = BTreeMap::new();
    for (name, handle) in &handles {
        let id = live_worker_id(&app, scenario.workers.pid(*handle)).await;
        let _previous = worker_ids.insert(*name, id);
    }
    let started = when_range_open(async || {
        app.start(program::reprice_call(
            mode,
            RepriceIn {
                skus: SKU_COUNT,
                gated: GATED_SKUS,
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of reprice: {other:?}"),
    };

    // limit_where per_creating_run: the limit admits four of the forty runs of this creating run, and the other
    // thirty-six wait for a place, in the bucket of the run that made them.
    let four_stand_at_gate = async || {
        let key = LimitKey::CreatingRun(RunId::Workflow(run.id().clone()));
        let held = match app
            .limits()
            .list_runs(
                LIMIT_NAME,
                key.clone(),
                Some(LimitRole::HoldsPlace),
                PageRequest::first(PAGE_SIZE),
            )
            .await
        {
            Ok(page) => page,
            Err(reason) => panic!("list the holders of {LIMIT_NAME}: {reason}"),
        };
        let waiting = match app
            .limits()
            .list_runs(
                LIMIT_NAME,
                key,
                Some(LimitRole::WaitsForPlace),
                PageRequest::first(PAGE_SIZE),
            )
            .await
        {
            Ok(page) => page,
            Err(reason) => panic!("list the waiters of {LIMIT_NAME}: {reason}"),
        };
        let stands = price_starts(&url, "price").await.len();
        if held.items.len() == LIMIT_MAX_OPEN as usize
            && waiting.items.len() == (SKU_COUNT - LIMIT_MAX_OPEN) as usize
        {
            return (stands >= LIMIT_MAX_OPEN as usize).then_some(stands);
        }
        None
    };
    let stands = wait_until(
        four_stand_at_gate,
        STEP_BOUND,
        "four places held, thirty-six runs waiting",
    )
    .await;
    // guarantee: D15p
    assert_eq!(
        stands, LIMIT_MAX_OPEN as usize,
        "{stands} price bodies started under a limit of {LIMIT_MAX_OPEN}"
    );
    let at_gate = price_starts(&url, "price").await;
    let gate_keys: BTreeSet<String> = at_gate.iter().map(|start| start.key.clone()).collect();
    let expected_gate_keys: BTreeSet<String> = ["0", "1", "2", "3"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    // guarantee: D17p
    assert_eq!(
        gate_keys, expected_gate_keys,
        "places go in arrival order: {at_gate:?}"
    );

    // The victim is the worker that holds most of the four bodies (by the pid of each body in the ledger).
    let mut pids_by_worker: BTreeMap<&str, BTreeSet<u32>> = BTreeMap::new();
    for (name, handle) in &handles {
        let pid = scenario.workers.pid(*handle);
        let descendants = scenario
            .workers
            .get(*handle)
            .descendants()
            .expect("the children of the worker");
        let mut pids = descendants;
        let _inserted = pids.insert(pid);
        let _previous = pids_by_worker.insert(*name, pids);
    }
    let mut held_by: BTreeMap<&str, usize> = BTreeMap::new();
    for (name, _) in &handles {
        let pids = &pids_by_worker[*name];
        let count = at_gate
            .iter()
            .filter(|start| pids.contains(&start.pid))
            .count();
        let _previous = held_by.insert(*name, count);
    }
    let victim_name = handles
        .iter()
        .map(|(name, _)| *name)
        .fold(handles[0].0, |best, name| {
            if held_by[name] > held_by[best] {
                name
            } else {
                best
            }
        });
    let victim_handle = handles
        .iter()
        .find(|(name, _)| *name == victim_name)
        .map(|(_, handle)| *handle)
        .expect("the victim handle");
    // guarantee: D57p
    assert!(
        held_by[victim_name] >= 1,
        "no worker holds a body: {held_by:?}"
    );
    let victim_pids = &pids_by_worker[victim_name];
    let lost_skus: BTreeSet<String> = at_gate
        .iter()
        .filter(|start| victim_pids.contains(&start.pid))
        .map(|start| start.key.clone())
        .collect();
    let killed_worker = worker_ids[victim_name].clone();
    let _exit = scenario
        .workers
        .get(victim_handle)
        .kill_tree()
        .expect("the kill of the victim worker");
    // guarantee: D13p
    assert!(
        !scenario
            .workers
            .get(victim_handle)
            .alive()
            .expect("poll the killed worker"),
        "the killed worker is still alive"
    );
    let replacement = scenario
        .workers
        .start(selection, "w3", &[])
        .expect("the replacement worker starts");
    let _replacement_id = live_worker_id(&app, scenario.workers.pid(replacement)).await;
    ledger::open_gate(&url, PRICE_GATE)
        .await
        .expect("the price gate opens");

    let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
    let expected_end = Repriced {
        count: SKU_COUNT,
        probes: PROBES_NEEDED,
        stopped: PROBE_REGIONS - PROBES_NEEDED,
    };
    match end {
        Ok(actual) => {
            // guarantee: D16p
            assert_eq!(actual, expected_end)
        }
        Err(failure) => panic!("reprice end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&expected_end),
    )
    .await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    // guarantee: D05p
    assert_eq!(
        invariants::read_text(&fresh, &run).await,
        completed_text(&expected_end),
        "a fresh app read another outcome"
    );
    fresh.close().await;

    // The steps: forty price steps and five probe steps, in program order.
    let steps = invariants::steps(&app, &run).await;
    let task_numbers: Vec<u32> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::Task)
        .map(StepFacts::number)
        .collect();
    // guarantee: R2
    assert_eq!(
        task_numbers.len(),
        (SKU_COUNT + PROBE_REGIONS) as usize,
        "{task_numbers:?}"
    );
    let mut price_refs = Vec::new();
    for number in &task_numbers[..SKU_COUNT as usize] {
        let made = invariants::step_run_id(&app, &run, StepAddress::Number(*number))
            .await
            .unwrap_or_else(|| panic!("price step {number} made no run"));
        let id = task_id(made, "price step");
        price_refs.push(program::price_task_ref(id));
    }
    let mut probe_refs = Vec::new();
    for number in &task_numbers[SKU_COUNT as usize..] {
        let made = invariants::step_run_id(&app, &run, StepAddress::Number(*number))
            .await
            .unwrap_or_else(|| panic!("probe step {number} made no run"));
        let id = task_id(made, "probe step");
        probe_refs.push(program::probe_task_ref(id));
    }
    for (number, sku) in task_numbers[..SKU_COUNT as usize].iter().zip(0..SKU_COUNT) {
        let found = match app.step(&run, *number, program::price_definition()).await {
            Ok(found) => found,
            Err(reason) => panic!("price step {number}: {reason}"),
        };
        assert!(
            matches!(found.outcome, Some(Ok(Price { sku: found_sku })) if found_sku == sku),
            "price step {sku}: {:?}",
            found.outcome
        );
    }
    let waits_all: Vec<&StepFacts> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::WaitForAll)
        .collect();
    assert_eq!(waits_all.len(), 1, "{waits_all:?}");
    assert!(
        matches!(waits_all[0], StepFacts::Ended(_)),
        "{:?}",
        waits_all[0]
    );
    let stops: Vec<&StepFacts> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::StopSteps)
        .collect();
    assert_eq!(stops.len(), 1, "{stops:?}");
    for (index, number) in task_numbers[SKU_COUNT as usize..].iter().enumerate() {
        let region = u32::try_from(index).expect("the region fits u32");
        let found = match app.step(&run, *number, program::probe_definition()).await {
            Ok(found) => found,
            Err(reason) => panic!("probe step {number}: {reason}"),
        };
        if region < PROBES_NEEDED {
            assert!(
                matches!(found.outcome, Some(Ok(Probe { region: found_region })) if found_region == region),
                "probe region {region}: {:?}",
                found.outcome
            );
        } else {
            match found.outcome {
                Some(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason {
                    NodeEndReason::Cancelled(cancelled) => assert_eq!(
                        cancelled.code,
                        NodeEndCancel::StoppedByWorkflowCode,
                        "probe region {region}: cancel code"
                    ),
                    other => panic!("probe region {region}: reason {other:?}"),
                },
                other => panic!("probe region {region}: outcome {other:?}"),
            }
        }
    }

    // The limit: no moment had more than four of the price runs open, and the places are all back.
    let starts = match ledger::start_times(&url, "price").await {
        Ok(times) => times,
        Err(error) => panic!("read the price starts: {error}"),
    };
    let applied = match ledger::effect_times(&url, "price").await {
        Ok(times) => times,
        Err(error) => panic!("read the price effects: {error}"),
    };
    let all_skus: BTreeSet<String> = (0..SKU_COUNT).map(|sku| sku.to_string()).collect();
    let started_skus: BTreeSet<String> = starts.keys().cloned().collect();
    let applied_skus: BTreeSet<String> = applied.keys().cloned().collect();
    assert_eq!(started_skus, all_skus);
    assert_eq!(applied_skus, all_skus);
    let spans: Vec<(DateTime<Utc>, DateTime<Utc>)> = all_skus
        .iter()
        .map(|sku| {
            let begin = starts[sku]
                .first()
                .copied()
                .unwrap_or_else(|| panic!("price {sku} has no start"));
            (begin, applied[sku])
        })
        .collect();
    // guarantee: D20p
    assert_eq!(
        max_overlap(&spans),
        LIMIT_MAX_OPEN as usize,
        "{} price runs open at once",
        max_overlap(&spans)
    );
    for role in [LimitRole::HoldsPlace, LimitRole::WaitsForPlace] {
        let left = match app
            .limits()
            .list_runs(
                LIMIT_NAME,
                LimitKey::All,
                Some(role),
                PageRequest::first(PAGE_SIZE),
            )
            .await
        {
            Ok(page) => page,
            Err(reason) => panic!("list {role:?} of {LIMIT_NAME}: {reason}"),
        };
        assert!(left.items.is_empty(), "{role:?}: {:?}", left.items);
    }

    // effects_once, bodies_bounded: a body that the kill ended started a second time, every other once.
    let completing_regions = ["0", "1"];
    let all_sku_refs: Vec<&str> = all_skus.iter().map(String::as_str).collect();
    invariants::check_effects_once(
        &url,
        &effect_set(&[("price", &all_sku_refs), ("probe", &completing_regions)]),
    )
    .await;
    let mut expected_starts = BTreeMap::new();
    for sku in &all_skus {
        let count = usize::from(lost_skus.contains(sku)) + 1;
        let _previous = expected_starts.insert(body_key("price", sku), count);
    }
    for region in 0..PROBE_REGIONS {
        let _previous = expected_starts.insert(body_key("probe", &region.to_string()), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;

    // history_matches_effects: attempts per price run equal the body starts; the completed attempts equal the effects.
    let mut attempts_runs = Vec::new();
    let mut price_attempts: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
    for (sku, price_ref) in price_refs.iter().enumerate() {
        let attempts = invariants::attempts(&app, price_ref).await;
        let _previous = price_attempts.insert(sku.to_string(), attempts.clone());
        attempts_runs.push(AttemptsOfBody {
            label: body_key("price", &sku.to_string()),
            attempts,
        });
    }
    invariants::check_tokens_grow_with_keys(&url, "price", &[], &price_attempts).await;
    for (region, probe_ref) in probe_refs.iter().take(PROBES_NEEDED as usize).enumerate() {
        let attempts = invariants::attempts(&app, probe_ref).await;
        attempts_runs.push(AttemptsOfBody {
            label: body_key("probe", &region.to_string()),
            attempts,
        });
    }
    check_attempts_match_ledger(&url, &attempts_runs, &[]).await;

    // crash_traceable: each lost body's first attempt reads ATTEMPT_LOST_WITH_WORKER on the killed worker.
    let mut lost_count = 0usize;
    for (sku, price_ref) in price_refs.iter().enumerate() {
        let facts = invariants::attempts(&app, price_ref).await;
        let sku_text = sku.to_string();
        if lost_skus.contains(&sku_text) {
            assert_eq!(facts.len(), 2, "price {sku}: {facts:?}");
            lost_count += invariants::check_lost_then_retried(
                &facts,
                &killed_worker,
                &format!("price {sku}"),
                true,
            );
        } else {
            assert_eq!(facts.len(), 1, "price {sku}: {facts:?}");
            assert!(
                matches!(facts[0], AttemptFacts::Ended(_)),
                "price {sku}: {:?}",
                facts[0]
            );
        }
    }
    assert_eq!(lost_count, lost_skus.len(), "{lost_skus:?}");
    let _lost_wake_ups = invariants::check_lost_wake_ups_with(
        &app,
        &run,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;

    // The wait_all_list step ended once, after the last price effect; the wake-ups ran on the three workers only.
    let last_effect = applied.values().max().cloned().expect("the price effects");
    let history = invariants::history(&app, &run).await;
    let ended_all: Vec<DateTime<Utc>> = history
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::StepRecorded {
                kind: StepKind::WaitForAll,
                state: StepStateCode::Succeeded,
                ..
            } => Some(row.at),
            _ => None,
        })
        .collect();
    assert_eq!(ended_all.len(), 1, "{ended_all:?}");
    assert!(
        ended_all[0] >= last_effect,
        "wait_all_list ended at {}, last price effect at {last_effect}",
        ended_all[0]
    );
    let replacement_worker = live_worker_id(&app, scenario.workers.pid(replacement)).await;
    let known: HashSet<WorkerId> = worker_ids
        .values()
        .cloned()
        .chain(std::iter::once(replacement_worker.clone()))
        .collect();
    let surviving: HashSet<WorkerId> = handles
        .iter()
        .filter(|(name, _)| *name != victim_name)
        .map(|(name, _)| worker_ids[name].clone())
        .chain(std::iter::once(replacement_worker.clone()))
        .collect();
    let mut wake_up_workers: HashSet<WorkerId> = HashSet::new();
    for row in &history {
        if let WorkflowRunEvent::WakeUpEnded { worker, .. } = &row.event {
            assert!(
                known.contains(worker),
                "a wake-up ran on an unknown worker: {:?}",
                row.event
            );
            let _inserted = wake_up_workers.insert(worker.clone());
        }
    }
    assert!(
        surviving.is_subset(&wake_up_workers),
        "wake-ups ran on {wake_up_workers:?}, surviving workers are {surviving:?}"
    );

    // lineage and no_stuck_run.
    invariants::check_origin(&app, &run, &Origin::SentByCaller).await;
    for (number, price_ref) in task_numbers[..SKU_COUNT as usize]
        .iter()
        .zip(price_refs.iter())
    {
        let expected = Origin::SentByRun {
            run_id: RunId::Workflow(run.id().clone()),
            step: Some(*number),
        };
        invariants::check_task_origin(&app, price_ref, &expected).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => dur_03_a_per_creating_run_limit_paces_forty_steps_through_a_worker_kill_and_a_first_k_wait_stops_the_rest_isolated,
        SharedAsync => dur_03_a_per_creating_run_limit_paces_forty_steps_through_a_worker_kill_and_a_first_k_wait_stops_the_rest_shared_async,
        SharedThread => dur_03_a_per_creating_run_limit_paces_forty_steps_through_a_worker_kill_and_a_first_k_wait_stops_the_rest_shared_thread,
    ]
);
