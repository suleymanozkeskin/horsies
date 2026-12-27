//! Scenario FLT-09: the attempt of a killed worker ends within the death span and a few beat intervals.

use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    AttemptEnd, AttemptFacts, BuiltInCode, Client, EndedBy, Reason, ReasonCode, SendOutcome,
    WaitAnswer, WaitError, WorkerEntry, WorkerId,
};
use perennial_e2e::flt_helpers::{
    DEATH_WATCH_BOUND, RECOVERY_SPAN_OF_PROFILE, check_fresh_read, send_task,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until};
use perennial_e2e::invariants::{self, body_key, effect_set};
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::recovery_bound::{self as program, BOUND_STAGE, Label};
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const LABEL: &str = "T";
const MACHINE_SLACK: Duration = Duration::from_secs(3);
const END_AFTER_KILL_BOUND: Duration =
    Duration::from_secs(DEATH_WATCH_BOUND.as_secs() + MACHINE_SLACK.as_secs());

async fn beat_of(app: &Client, worker: &WorkerId) -> DateTime<Utc> {
    let health = app.ops().health().await.expect("health read");
    for entry in health.workers {
        if let WorkerEntry::Reported(facts) = entry
            && &facts.id == worker
        {
            return facts.last_beat_at;
        }
    }
    panic!("worker {worker} is not in the health read");
}

async fn wait_body_starts(url: &str, body: &str, key: &str, count: usize) {
    let read = async || {
        let starts: Vec<_> = invariants::ledger_starts(url, Some(body))
            .await
            .into_iter()
            .filter(|start| start.key == key)
            .collect();
        (starts.len() >= count).then_some(starts)
    };
    let _ = wait_until(read, STEP_BOUND, &format!("{count} starts of {body} {key}")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flt_09_the_attempt_of_a_killed_worker_ends_within_the_death_span_and_a_few_beats() {
    let mut scenario = Scenario::start(WORKER, "flt09")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RecoveryBound, Mode::Isolated);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let first_pid = scenario.workers.pid(first);
    let second_pid = scenario.workers.pid(second);
    let app = producer(program::definitions(), &url).expect("the producer");
    let id_first = live_worker_id(&app, first_pid).await;
    let id_second = live_worker_id(&app, second_pid).await;

    let run = match send_task(&app, || {
        program::hold_call(Label {
            label: LABEL.to_owned(),
        })
    })
    .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("send of the task: {other:?}"),
    };
    wait_body_starts(&url, BOUND_STAGE, LABEL, 1).await;
    let attempts = invariants::attempts(&app, &run).await;
    // guarantee: B23
    // guarantee: L17
    assert_eq!(attempts.len(), 1, "attempts: {attempts:?}");
    // guarantee: L2
    assert!(
        matches!(attempts[0], AttemptFacts::Open(_)),
        "attempts: {attempts:?}"
    );
    let owner_id = attempts[0].worker().clone();
    let (owner, survivor, owner_id) = if owner_id == id_first {
        (first, second, id_first)
    } else {
        assert_eq!(owner_id, id_second);
        (second, first, id_second)
    };

    let last_beat = beat_of(&app, &owner_id).await;
    let killed_at = Utc::now();
    scenario
        .workers
        .get(owner)
        .kill_tree()
        .expect("the kill of the owner worker");
    match app
        .wait(
            &run,
            Duration::from_secs((END_AFTER_KILL_BOUND + STEP_BOUND).as_secs()),
        )
        .await
    {
        Ok(WaitAnswer::Completed(value)) => panic!("the run completed: {value:?}"),
        Ok(WaitAnswer::StillOpen(open)) => panic!("the run is still open: {open:?}"),
        Err(WaitError::NotCompleted(not_completed)) => {
            assert_eq!(
                Reason::code(&not_completed.reason),
                ReasonCode::AttemptLostWithWorker,
                "{not_completed:?}"
            );
        }
        Err(WaitError::Failed(never)) => match never {},
        Err(WaitError::NotRead(reason)) => panic!("the run cannot be read: {reason:?}"),
    }
    let facts = invariants::attempts(&app, &run).await;
    assert_eq!(facts.len(), 1, "attempts: {facts:?}");
    let ended_at = match &facts[0] {
        AttemptFacts::Ended(ended) => invariants::attempt_end_time(&ended.end),
        other => panic!("the attempt is not ended: {other}"),
    };
    let after_last_beat = ended_at - last_beat;
    let after_kill = ended_at - killed_at;
    println!("FLT-09: ended {after_last_beat} after the last beat, {after_kill} after the kill");
    assert!(
        after_last_beat >= chrono::Duration::from_std(RECOVERY_SPAN_OF_PROFILE).expect("duration"),
        "the attempt ended {after_last_beat} after the last beat, before the death and settle spans {RECOVERY_SPAN_OF_PROFILE:?}"
    );
    assert!(
        after_kill <= chrono::Duration::from_std(END_AFTER_KILL_BOUND).expect("duration"),
        "the attempt ended {after_kill} after the kill, above the bound {END_AFTER_KILL_BOUND:?}"
    );
    match &facts[0] {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::EndedByEngine { code, ended_by, .. } => {
                assert_eq!(
                    *code,
                    perennial::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker),
                    "{ended:?}"
                );
                assert_eq!(*ended_by, EndedBy::Recovery, "{ended:?}");
            }
            other => panic!("the attempt end: {other:?}"),
        },
        other => panic!("the attempt: {other}"),
    }
    assert_eq!(facts[0].worker(), &owner_id, "{:?}", facts[0]);
    assert!(
        scenario
            .workers
            .get(survivor)
            .alive()
            .expect("poll survivor"),
        "the surviving worker is not alive"
    );
    invariants::check_effects_once(&url, &effect_set(&[])).await;
    let expected_starts: std::collections::BTreeMap<invariants::BodyKey, usize> =
        [(body_key(BOUND_STAGE, LABEL), 1)].into_iter().collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;
    let expected_text = invariants::read_text(&app, &run).await;
    check_fresh_read(program::definitions(), &url, &run, &expected_text).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
