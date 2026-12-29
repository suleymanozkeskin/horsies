//! Scenario CMP-09 (composition): runs that runs make and never wait for survive a kill and a replay.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, Origin, PageRequest, RunEndKind, RunFilter,
    RunId, RunSummary, StartOutcome, StepError, StepKind, TaskRunOpenCode, TaskRunState,
    WaitAnswer, WaitError,
    sets::{GraphRunEndReason, NodeEndReason},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{child_run, wait_body_keys, wait_effect_keys, wait_for_end};
use perennial_e2e::invariants::{
    self, BodyKey, PAGE_SIZE, StepAddress, body_key, completed_text, effect_set, origin_text,
    workflow_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND};
use perennial_e2e::obs_ver_helpers::task_run_refs;
use perennial_e2e::programs::digest::{
    self as program, CleanedUp, DIGEST_GATE, DigestIn, Digested, EMAIL3_GATE, EMAILS, Emailed,
    HELD_EMAIL_DAY,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::wrk_txn_helpers::wait_for_task_end;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const DAY: &str = "d1";
const END_BOUND: Duration = Duration::from_secs(RECOVERY_BOUND.as_secs() + 30);
const ROLLUP_STEP: u32 = EMAILS + 1;
const MARK_STEP: u32 = EMAILS + 2;

fn email_keys() -> Vec<String> {
    (1..=EMAILS)
        .map(|number| format!("{DAY}:{number}"))
        .collect()
}

async fn list_runs(app: &Client, filter: impl Into<RunFilter>) -> Vec<RunSummary> {
    match app
        .ops()
        .list_runs(filter, PageRequest::first(PAGE_SIZE))
        .await
    {
        Ok(page) => page.items,
        Err(reason) => panic!("list runs: {reason}"),
    }
}

async fn scenario_detail(mode: Mode) -> String {
    let mut scenario = Scenario::start(WORKER, "cmp09")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Digest, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let killed_worker = live_worker_id(&app, first_pid).await;
    let started = when_range_open(async || {
        app.start(program::digest_call(
            mode,
            DigestIn {
                day: DAY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let root = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of nightly_digest: {other:?}"),
    };

    let keys = email_keys();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    wait_effect_keys(&url, "email", &key_refs).await;
    wait_effect_keys(&url, "archive", &[DAY]).await;
    wait_effect_keys(&url, "cleanup", &[DAY]).await;
    wait_body_keys(&url, "mark_sent", &[DAY], 1).await;
    let rollup_id = workflow_id(
        child_run(
            &app,
            &root,
            StepAddress::Number(ROLLUP_STEP),
            "the run of the keyed rollup",
        )
        .await,
        "rollup",
    );
    let rollup = program::rollup_ref(rollup_id);

    let rollup_end = wait_until(
        async || match invariants::wait_now(&app, &rollup).await {
            Ok(WaitAnswer::StillOpen(_)) => None,
            other => Some(other),
        },
        STEP_BOUND,
        "the rollup ended",
    )
    .await;
    // guarantee: D16p
    assert!(
        matches!(
            invariants::wait_now(&app, &root).await,
            Ok(WaitAnswer::StillOpen(_))
        ),
        "the digest ended before the kill"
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
    ledger::open_gate(&url, DIGEST_GATE)
        .await
        .expect("the digest gate opens");
    let end = wait_for_end(&app, &root, END_BOUND).await;
    let expected_digest = Digested {
        day: DAY.to_owned(),
    };
    match end {
        Ok(actual) => {
            // guarantee: D19p
            assert_eq!(actual, expected_digest, "nightly_digest end")
        }
        Err(failure) => panic!("nightly_digest end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &root,
        RunEndKind::Completed,
        &completed_text(&expected_digest),
    )
    .await;

    // The replay made no second run: three sends and one keyed start stand in the journal, and one run per key exists.
    let steps = invariants::steps(&app, &root).await;
    let shape: Vec<(u32, StepKind)> = steps
        .iter()
        .map(|step| (step.number(), step.kind()))
        .collect();
    // guarantee: T08p
    // guarantee: D02p
    assert_eq!(
        shape,
        vec![
            (1, StepKind::Send),
            (2, StepKind::Send),
            (3, StepKind::Send),
            (ROLLUP_STEP, StepKind::Start),
            (MARK_STEP, StepKind::Task),
        ],
        "the steps of the digest"
    );
    let rollups = invariants::every_workflow_run(&app, program::rollup_definition()).await;
    let rollup_runs: Vec<RunId> = rollups.iter().map(RunSummary::run_id).collect();
    // guarantee: C18
    assert_eq!(
        rollup_runs,
        vec![RunId::Workflow(rollup.id().clone())],
        "the rollup runs"
    );

    // The three emails ended COMPLETED, each read through the step of the digest.
    let mut emails: Vec<(u32, program::SendEmailRef)> = Vec::new();
    for number in 1..=EMAILS {
        let found = invariants::step_run_id(&app, &root, StepAddress::Number(number))
            .await
            .unwrap_or_else(|| panic!("step {number} made no run"));
        let id = invariants::task_id(found, "send_email");
        let email = program::send_email_ref(id);
        let done = match invariants::wait_now(&app, &email).await {
            Ok(WaitAnswer::Completed(done)) => done,
            other => panic!("email {number}: wait read {other:?}"),
        };
        // guarantee: E7
        assert_eq!(
            done,
            program::Emailed {
                day: DAY.to_owned(),
                number,
            },
            "email {number}"
        );
        let expected_origin = Origin::SentByRun {
            run_id: RunId::Workflow(root.id().clone()),
            step: Some(number),
        };
        invariants::check_task_origin(&app, &email, &expected_origin).await;
        emails.push((number, email));
    }
    match rollup_end {
        Err(WaitError::NotCompleted(not_completed)) => assert!(
            matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_)),
            "the rollup end: {:?}",
            not_completed.reason
        ),
        other => panic!("the rollup end: {other:?}"),
    }
    let _rollup_read = invariants::check_end_reads(
        &app,
        &rollup,
        RunEndKind::Failed,
        |waited| {
            matches!(
                waited,
                Err(WaitError::NotCompleted(not_completed))
                    if matches!(not_completed.reason, GraphRunEndReason::EndJoinNotMet(_))
            )
        },
        "rollup",
    )
    .await;
    let rollup_origin = Origin::SentByRun {
        run_id: RunId::Workflow(root.id().clone()),
        step: Some(ROLLUP_STEP),
    };
    invariants::check_origin(&app, &rollup, &rollup_origin).await;
    invariants::check_origin(&app, &root, &Origin::SentByCaller).await;

    // Fresh app reads: same root and email outcomes.
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    assert_eq!(
        invariants::read_text(&fresh, &root).await,
        invariants::read_text(&app, &root).await,
        "a fresh app read another outcome of the digest"
    );
    for (number, email) in &emails {
        assert_eq!(
            invariants::read_text(&fresh, email).await,
            invariants::read_text(&app, email).await,
            "a fresh app read another outcome of email {number}"
        );
    }
    fresh.close().await;

    // The defect of the aggregate body: a wait through an app that it kept is refused, and the attempt ends with the
    // unhandled exception that names the defect; the sends and starts that came before it stand.
    let aggregate_found = child_run(
        &app,
        &rollup,
        StepAddress::Node("aggregate"),
        "the run of aggregate",
    )
    .await;
    let aggregate_id = invariants::task_id(aggregate_found, "aggregate");
    let aggregate_run = program::aggregate_ref(aggregate_id.clone());
    let aggregate_attempts = invariants::attempts(&app, &aggregate_run).await;
    assert_eq!(aggregate_attempts.len(), 1, "{aggregate_attempts:?}");
    match &aggregate_attempts[0] {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::EndedByEngine { code, .. } => {
                assert_eq!(
                    *code,
                    perennial::AttemptEndCode::BuiltIn(BuiltInCode::UnhandledException),
                    "{ended:?}"
                )
            }
            other => panic!("aggregate attempt end: {other:?}"),
        },
        other => panic!("aggregate attempt {other}"),
    }
    let node = app
        .step(&rollup, "aggregate", program::aggregate_definition())
        .await
        .expect("the aggregate node");
    let detail = match node.outcome {
        Some(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason {
            NodeEndReason::BuiltInFailure(failure) => match failure.detail {
                Some(detail) => detail,
                None => panic!(
                    "the aggregate failure {} has no detail",
                    failure.code.text()
                ),
            },
            other => panic!("the aggregate failure reason: {other:?}"),
        },
        other => panic!("the aggregate node outcome: {other:?}"),
    };

    // Lineage of the runs that a task body made.
    let cleanups = invariants::every_workflow_run(&app, program::cleanup_definition()).await;
    assert_eq!(cleanups.len(), 1, "the cleanup runs: {cleanups:?}");
    let cleanup_id = match &cleanups[0] {
        RunSummary::Workflow(row) => row.run_id.clone(),
        RunSummary::Task(_) => panic!("a cleanup run is no task"),
    };
    let cleanup = program::cleanup_ref(cleanup_id);
    let cleaned = match invariants::wait_now(&app, &cleanup).await {
        Ok(WaitAnswer::Completed(cleaned)) => cleaned,
        other => panic!("cleanup wait read {other:?}"),
    };
    assert_eq!(
        cleaned,
        CleanedUp {
            day: DAY.to_owned()
        }
    );
    let origin = Origin::SentByRun {
        run_id: RunId::Task(aggregate_id.clone()),
        step: None,
    };
    invariants::check_origin(&app, &cleanup, &origin).await;
    let origin_string = origin_text(&origin);
    let node_origin = origin_text(&Origin::SentByRun {
        run_id: RunId::Workflow(rollup.id().clone()),
        step: Some(1),
    });
    let rollup_origin_text = origin_text(&rollup_origin);

    // effects_once and bodies_bounded.
    let archive_origin_key = format!("{DAY}|{origin_string}");
    let aggregate_origin_key = format!("{DAY}|{node_origin}");
    let aggregate_root_key = format!("{DAY}|{rollup_origin_text}");
    let origin_refs = [archive_origin_key.as_str()];
    let aggregate_origin_refs = [aggregate_origin_key.as_str()];
    let aggregate_root_refs = [aggregate_root_key.as_str()];
    let day_refs = [DAY];
    let effects = effect_set(&[
        ("email", key_refs.as_slice()),
        ("archive", &day_refs),
        ("cleanup", &day_refs),
        ("mark_sent", &day_refs),
        ("archive_origin", &origin_refs),
        ("archive_root_origin", &origin_refs),
        ("aggregate_origin", &aggregate_origin_refs),
        ("aggregate_root_origin", &aggregate_root_refs),
    ]);
    invariants::check_effects_once(&url, &effects).await;
    let mut starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for key in &keys {
        let _previous = starts.insert(body_key("email", key), 1);
    }
    let _previous = starts.insert(body_key("aggregate", DAY), 1);
    let _previous = starts.insert(body_key("archive", DAY), 1);
    let _previous = starts.insert(body_key("cleanup", DAY), 1);
    let _previous = starts.insert(body_key("mark_sent", DAY), 2);
    invariants::check_body_starts(&url, &starts).await;
    invariants::check_tokens_grow(&url, "mark_sent", &[]).await;

    // crash_traceable.
    let mark_found = invariants::step_run_id(&app, &root, StepAddress::Number(MARK_STEP))
        .await
        .unwrap_or_else(|| panic!("step {MARK_STEP} made no run"));
    let mark_run = program::mark_sent_ref(invariants::task_id(mark_found, "mark_sent"));
    let lost = invariants::check_lost_then_retried(
        &invariants::attempts(&app, &mark_run).await,
        &killed_worker,
        "mark_sent",
        true,
    );
    assert_eq!(lost, 1, "mark_sent lost {lost} attempts");
    let _lost_root = invariants::check_lost_wake_ups_with(
        &app,
        &root,
        &killed_worker,
        invariants::LostWakeUpExpectation::allowing_no_loss(),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
    detail
}

async fn scenario(mode: Mode) {
    let detail = scenario_detail(mode).await;
    assert!(
        detail.contains("PerennialDefect"),
        "the aggregate failure detail: {detail}"
    );
}

scenario_per_mode!(
    scenario,
    [
        Isolated => cmp_09_runs_that_runs_make_and_never_wait_for_survive_a_kill_and_a_replay_isolated,
        SharedAsync => cmp_09_runs_that_runs_make_and_never_wait_for_survive_a_kill_and_a_replay_shared_async,
        SharedThread => cmp_09_runs_that_runs_make_and_never_wait_for_survive_a_kill_and_a_replay_shared_thread,
    ]
);

async fn sent_run_untouched(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "cmp09_sent")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Digest, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker = live_worker_id(&app, first_pid).await;
    let call = program::digest_call(
        mode,
        DigestIn {
            day: HELD_EMAIL_DAY.to_owned(),
        },
    );
    let root = match when_range_open(async || app.start(call.clone()).await).await {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of nightly_digest: {other:?}"),
    };
    // Every email body stands at its gate, so each sent run is open when the digest returns.
    let keys: Vec<String> = (1..=EMAILS)
        .map(|number| format!("{HELD_EMAIL_DAY}:{number}"))
        .collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    wait_body_keys(&url, "email", &key_refs, 1).await;
    wait_body_keys(&url, "mark_sent", &[HELD_EMAIL_DAY], 1).await;
    ledger::open_gate(&url, DIGEST_GATE)
        .await
        .expect("the digest gate opens");
    let expected = Digested {
        day: HELD_EMAIL_DAY.to_owned(),
    };
    match wait_for_end(&app, &root, STEP_BOUND).await {
        Ok(actual) => assert_eq!(actual, expected),
        Err(failure) => panic!("nightly_digest end: {failure}"),
    }
    let refs = task_run_refs(&app, &root, &[EMAILS], program::send_email_ref).await;
    let email = &refs[0];
    let state = app.state(email).await;
    // guarantee: D16p
    assert!(
        matches!(&state, Ok(found) if matches!(&found.state, TaskRunState::Open(open) if open.code == TaskRunOpenCode::Running)),
        "sent run of the returned sender: {state:?}"
    );
    let waited = app.wait(email, Duration::ZERO).await;
    // guarantee: D16p
    assert!(
        matches!(&waited, Ok(WaitAnswer::StillOpen(_))),
        "sent run of the returned sender: {waited:?}"
    );
    let open = invariants::attempts(&app, email).await;
    // guarantee: D16p
    assert!(
        matches!(open.as_slice(), [AttemptFacts::Open(_)]),
        "sent run of the returned sender: {open:?}"
    );

    ledger::open_gate(&url, EMAIL3_GATE)
        .await
        .expect("the email gate opens");
    let done = wait_for_task_end(&app, email, STEP_BOUND).await;
    let expected_email = Emailed {
        day: HELD_EMAIL_DAY.to_owned(),
        number: EMAILS,
    };
    // guarantee: D16p
    assert!(
        matches!(&done, Ok(actual) if *actual == expected_email),
        "sent run of the returned sender: {done:?}"
    );
    let stops: BTreeSet<String> = ledger::effects(&url)
        .await
        .expect("the effects")
        .into_iter()
        .filter(|effect| effect.effect == "email3_stop")
        .map(|effect| effect.key)
        .collect();
    // guarantee: D16p
    assert_eq!(
        stops,
        BTreeSet::from([format!("{HELD_EMAIL_DAY}|none")]),
        "sent run of the returned sender"
    );
    // The gate held the other emails of the day too: they end on their own.
    for number in 1..EMAILS {
        let sent = task_run_refs(&app, &root, &[number], program::send_email_ref).await;
        let emailed = wait_for_task_end(&app, &sent[0], STEP_BOUND).await;
        let expected = Emailed {
            day: HELD_EMAIL_DAY.to_owned(),
            number,
        };
        assert!(
            matches!(&emailed, Ok(actual) if *actual == expected),
            "email {number} of the returned sender: {emailed:?}"
        );
    }
    // The digest did not wait for its rollup, and the rollup starts a clean-up and sends an archive that nobody waits for:
    // each ends alone. The workflow runs are read first: only an open one can still send a task run.
    wait_until(
        async || {
            let open =
                RunFilter::open_workflow_runs().states(&[perennial::OpenWorkflowRunState::Active]);
            if !list_runs(&app, open).await.is_empty() {
                return None;
            }
            list_runs(&app, RunFilter::open_task_runs())
                .await
                .is_empty()
                .then_some(())
        },
        STEP_BOUND,
        "the rollup, its clean-up and its archive ended",
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    sent_run_untouched,
    [
        Isolated => cmp_09_a_sent_run_is_untouched_when_the_sender_returns_isolated,
        SharedAsync => cmp_09_a_sent_run_is_untouched_when_the_sender_returns_shared_async,
        SharedThread => cmp_09_a_sent_run_is_untouched_when_the_sender_returns_shared_thread,
    ]
);
