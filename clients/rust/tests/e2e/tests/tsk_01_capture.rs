//! Scenario TSK-01: payment capture on two workers: exponential retries that recover, exhaust, end at once and
//! stop at a deadline; output chunks and published values across attempts; fencing tokens; a start-by deadline that
//! passes behind a queue cap; a begun attempt that outlives its deadline; a wait that times out.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptFacts, Client, Deadline, Origin, OutputPosition, OutputWaitAnswer,
    PublishedAnswer, Reason, ReasonCode, RunEndKind, SendOutcome, TaskRunStatus, WaitAnswer,
    WaitError,
};
use horsies_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use horsies_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use horsies_e2e::invariants::{self, BodyKey, body_key, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mod_helpers::ended_attempt;
use horsies_e2e::programs::capture::{
    self as program, CaptureError, CaptureIn, Captured, EVERY_ATTEMPT_START_BY,
    FIRST_ATTEMPT_START_BY, HOLD_GATE, Held, HoldIn, PROGRESS, RETRY_BASE,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const BUSY_CODE: &str = "TSK01_GATEWAY_BUSY";
const ATTEMPTS: [(&str, usize); 5] = [
    ("recovers", 3),
    ("exhausts", 4),
    ("not_listed", 1),
    ("blocked", 1),
    ("outlives", 1),
];

fn attempt_count(case: &str) -> usize {
    ATTEMPTS
        .iter()
        .find(|(name, _)| *name == case)
        .map(|(_, count)| *count)
        .expect("a capture case")
}

fn published_text(case: &str) -> &'static str {
    match case {
        "recovers" => "3<2<1<none",
        "exhausts" => "4<3<2<1<none",
        "not_listed" | "blocked" | "outlives" => "1<none",
        other => panic!("no published text for {other}"),
    }
}

fn busy_attempts(case: &str) -> usize {
    match case {
        "recovers" => 2,
        "exhausts" => 4,
        "blocked" => 1,
        "not_listed" | "outlives" => 0,
        other => panic!("no busy count for {other}"),
    }
}

fn delay_before(attempt_number: usize) -> chrono::Duration {
    let seconds = RETRY_BASE.as_secs() * (1_u64 << (attempt_number - 2));
    chrono::Duration::from_std(Duration::from_secs(seconds)).expect("a chrono delay")
}

async fn check_attempts(
    app: &Client,
    run: &program::CaptureRef,
    case: &str,
    busy: usize,
) -> Vec<AttemptFacts> {
    let facts = invariants::attempts(app, run).await;
    // guarantee: R1
    assert_eq!(facts.len(), attempt_count(case), "{case}: {facts:?}");
    let ended: Vec<_> = facts
        .iter()
        .map(|attempt| ended_attempt(attempt, case))
        .collect();
    for (index, attempt) in ended.iter().take(busy).enumerate() {
        match &attempt.end {
            AttemptEnd::Failed { error, .. } => {
                // guarantee: R3
                assert_eq!(
                    error.code,
                    BUSY_CODE,
                    "{case} attempt {}: {attempt:?}",
                    index + 1
                )
            }
            other => panic!("{case} attempt {}: {other:?}", index + 1),
        }
    }
    for number in 2..=facts.len() {
        let previous = &ended[number - 2];
        let current = &ended[number - 1];
        let previous_end = invariants::attempt_end_time(&previous.end);
        let waited = current.claimed_at - previous_end;
        // guarantee: R4
        assert!(
            waited >= delay_before(number),
            "{case}: attempt {number} began {waited} after attempt {}",
            number - 1
        );
    }
    let last = ended.last().expect("a last attempt");
    if case == "not_listed" {
        match &last.end {
            AttemptEnd::Failed { error, .. } => {
                // guarantee: C11
                assert_eq!(error.code, "TSK01_CARD_DECLINED", "{case}: {last:?}")
            }
            other => panic!("{case}: {other:?}"),
        }
    }
    facts
}

async fn check_output(app: &Client, run: &program::CaptureRef, last_attempt: u32, end: RunEndKind) {
    let expected = vec![
        program::chunk_text(last_attempt, 1),
        program::chunk_text(last_attempt, 2),
    ];
    let mut positions: Vec<Option<OutputPosition>> = vec![None];
    if last_attempt > 1 {
        positions.push(Some(OutputPosition {
            attempt: 1,
            number: 2,
        }));
    }
    for after in positions {
        let read = app.wait_output(run, after, STEP_BOUND).await;
        match read {
            Ok(OutputWaitAnswer::OutputRead {
                attempt, chunks, ..
            }) => {
                // guarantee: C12
                assert_eq!(attempt, last_attempt, "after {after:?}: attempt");
                let numbers: Vec<u32> = chunks.iter().map(|chunk| chunk.number).collect();
                // guarantee: C13
                assert_eq!(numbers, vec![1, 2], "after {after:?}: chunk numbers");
                let data: Vec<Vec<u8>> = chunks.into_iter().map(|chunk| chunk.data).collect();
                // guarantee: C19
                assert_eq!(data, expected, "after {after:?}: chunk data");
            }
            other => panic!("after {after:?}: {other:?}"),
        }
    }
    let done = app
        .wait_output(
            run,
            Some(OutputPosition {
                attempt: last_attempt,
                number: 2,
            }),
            STEP_BOUND,
        )
        .await;
    match done {
        Ok(OutputWaitAnswer::OutputDone { end: done_end }) => {
            // guarantee: T01p
            assert_eq!(done_end, end, "the output end")
        }
        other => panic!("the output done: {other:?}"),
    }
}

fn starts_map() -> BTreeMap<BodyKey, usize> {
    let mut starts: BTreeMap<BodyKey, usize> = ATTEMPTS
        .iter()
        .map(|(case, count)| (body_key("capture", case), *count))
        .collect();
    let _previous = starts.insert(body_key("hold", "open"), 1);
    let _previous = starts.insert(body_key("slow_hold", "slow"), 1);
    starts
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "tsk01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Capture, mode);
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
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _first_id = live_worker_id(&app, first_pid).await;
    let _second_id = live_worker_id(&app, second_pid).await;

    let send_capture = async |case: &str, deadline: Option<Deadline>| {
        let call = program::capture_call(
            mode,
            CaptureIn {
                r#ref: case.to_owned(),
                case: case.to_owned(),
            },
        );
        let sent = match deadline {
            Some(deadline) => {
                let kept = deadline.clone();
                when_range_open(async || app.send(call.clone().deadline(kept.clone())).await).await
            }
            None => when_range_open(async || app.send(call.clone()).await).await,
        };
        match sent {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("capture {case}: {other:?}"),
        }
    };
    let send_wide = async |case: &str, deadline: Option<Deadline>| {
        let call = program::capture_wide_call(
            mode,
            CaptureIn {
                r#ref: case.to_owned(),
                case: case.to_owned(),
            },
        );
        let sent = match deadline {
            Some(deadline) => {
                let kept = deadline.clone();
                when_range_open(async || app.send(call.clone().deadline(kept.clone())).await).await
            }
            None => when_range_open(async || app.send(call.clone()).await).await,
        };
        match sent {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("capture_wide {case}: {other:?}"),
        }
    };

    let mut runs: BTreeMap<&str, program::CaptureRef> = BTreeMap::new();
    let _previous = runs.insert("recovers", send_capture("recovers", None).await);
    let _previous = runs.insert("exhausts", send_capture("exhausts", None).await);
    let _previous = runs.insert("not_listed", send_capture("not_listed", None).await);
    let _previous = runs.insert(
        "blocked",
        send_wide(
            "blocked",
            Some(Deadline::every_attempt_start_by(EVERY_ATTEMPT_START_BY)),
        )
        .await,
    );
    let _previous = runs.insert(
        "outlives",
        send_capture(
            "outlives",
            Some(Deadline::first_attempt_start_by(FIRST_ATTEMPT_START_BY)),
        )
        .await,
    );
    let held = app
        .send(program::hold_call(
            mode,
            HoldIn {
                r#ref: "open".to_owned(),
            },
        ))
        .await;
    let held_run = match held {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the hold send: {other:?}"),
    };

    // A start-by time that passes while the queue cap is held: slow_hold takes the only place of its queue.
    let slow = app
        .send(program::slow_hold_call(
            mode,
            HoldIn {
                r#ref: "slow".to_owned(),
            },
        ))
        .await;
    let slow_run = match slow {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the slow_hold send: {other:?}"),
    };
    wait_until(
        async || {
            (!invariants::ledger_starts(&url, Some("slow_hold"))
                .await
                .is_empty())
            .then_some(())
        },
        STEP_BOUND,
        "slow_hold holding the queue place",
    )
    .await;
    let late = app
        .send(
            program::late_capture_call(
                mode,
                HoldIn {
                    r#ref: "late".to_owned(),
                },
            )
            .deadline(Deadline::first_attempt_start_by(FIRST_ATTEMPT_START_BY)),
        )
        .await;
    let late_run = match late {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the late_capture send: {other:?}"),
    };

    // A wait that times out on an open run, then the gate opens.
    wait_until(
        async || {
            (!invariants::ledger_starts(&url, Some("hold"))
                .await
                .is_empty())
            .then_some(())
        },
        STEP_BOUND,
        "the hold task standing at its gate",
    )
    .await;
    let timed_out = app.wait(&held_run, Duration::from_millis(200)).await;
    // guarantee: T02p
    assert!(
        matches!(timed_out, Ok(WaitAnswer::StillOpen(_))),
        "the hold wait: {timed_out:?}"
    );
    match ledger::open_gate(&url, HOLD_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open hold gate: {error}"),
    }
    let held_end = app.wait(&held_run, STEP_BOUND).await;
    match held_end {
        Ok(WaitAnswer::Completed(value)) => {
            // guarantee: E19p
            assert_eq!(
                value,
                Held {
                    r#ref: "open".to_owned()
                }
            )
        }
        other => panic!("the hold end: {other:?}"),
    }

    // The ends of the capture cases, from the specification.
    for (case, run) in &runs {
        let ended = app.wait(run, STEP_BOUND * 2).await;
        match *case {
            "recovers" => match ended {
                Ok(WaitAnswer::Completed(Captured { r#ref, attempt })) => {
                    // guarantee: E7
                    assert_eq!(r#ref, "recovers");
                    // guarantee: C3
                    assert_eq!(attempt, 3);
                }
                other => panic!("recovers: {other:?}"),
            },
            "outlives" => match ended {
                Ok(WaitAnswer::Completed(Captured { r#ref, attempt })) => {
                    assert_eq!(r#ref, "outlives");
                    assert_eq!(attempt, 1);
                }
                other => panic!("outlives: {other:?}"),
            },
            "exhausts" => match ended {
                Err(WaitError::Failed(CaptureError::GatewayBusy { attempt })) => {
                    assert_eq!(attempt, 4)
                }
                other => panic!("exhausts: {other:?}"),
            },
            "not_listed" => match ended {
                Err(WaitError::Failed(CaptureError::CardDeclined { attempt })) => {
                    assert_eq!(attempt, 1)
                }
                other => panic!("not_listed: {other:?}"),
            },
            "blocked" => match ended {
                Err(WaitError::Failed(CaptureError::GatewayBusy { attempt })) => {
                    assert_eq!(attempt, 1)
                }
                other => panic!("blocked: {other:?}"),
            },
            other => panic!("no such case {other}"),
        }
    }
    let late_end = app.wait(&late_run, STEP_BOUND).await;
    match &late_end {
        Err(WaitError::NotCompleted(failure)) => assert_eq!(
            Reason::code(&failure.reason),
            ReasonCode::DeadlinePassedBeforeAttempt,
            "late_capture"
        ),
        other => panic!("late_capture: {other:?}"),
    }
    assert!(
        invariants::attempts(&app, &late_run).await.is_empty(),
        "an attempt began after the deadline"
    );
    let slow_end = app.wait(&slow_run, STEP_BOUND).await;
    match slow_end {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Held {
                r#ref: "slow".to_owned()
            }
        ),
        other => panic!("slow_hold: {other:?}"),
    }

    // Attempts: declared codes, backoff, output chunks and published values across attempts.
    let mut facts_by_case: BTreeMap<&str, Vec<AttemptFacts>> = BTreeMap::new();
    for (case, run) in &runs {
        let facts = check_attempts(&app, run, case, busy_attempts(case)).await;
        let _previous = facts_by_case.insert(*case, facts);
        let published = app.published(run, PROGRESS).await;
        match published {
            Ok(PublishedAnswer::Published(text)) => {
                assert_eq!(text, published_text(case), "{case}")
            }
            other => panic!("{case}: published {other:?}"),
        }
    }
    check_output(&app, &runs["recovers"], 3, RunEndKind::Completed).await;
    check_output(&app, &runs["exhausts"], 4, RunEndKind::Failed).await;
    check_output(&app, &runs["not_listed"], 1, RunEndKind::Failed).await;

    // State facts of an ended run.
    let recovers_state = app.state(&runs["recovers"]).await.expect("recovers state");
    match &recovers_state.state {
        TaskRunStatus::Ended(ended) => assert_eq!(ended.end, RunEndKind::Completed),
        other => panic!("recovers state: {other:?}"),
    }
    assert_eq!(recovers_state.task_name, "tsk01_capture");
    assert!(
        matches!(recovers_state.origin, Origin::SentByCaller),
        "{:?}",
        recovers_state.origin
    );
    assert!(recovers_state.deadline.is_none());
    let blocked_state = app.state(&runs["blocked"]).await.expect("blocked state");
    assert!(blocked_state.deadline.is_some());
    for case in ["exhausts", "not_listed", "blocked"] {
        let ended = app.state(&runs[case]).await.expect("case state");
        match &ended.state {
            TaskRunStatus::Ended(end) => assert_eq!(end.end, RunEndKind::Failed, "{case}"),
            other => panic!("{case} state: {other:?}"),
        }
    }

    // effects_once, bodies_bounded, history_matches_effects, no_overlap.
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("capture", &["recovers", "outlives"]),
            ("late_capture", &[]),
        ]),
    )
    .await;
    invariants::check_body_starts(&url, &starts_map()).await;
    invariants::check_tokens_grow(&url, "capture", &[]).await;
    let ledger_runs: Vec<AttemptsOfBody> = runs
        .keys()
        .map(|case| AttemptsOfBody {
            label: body_key("capture", case),
            attempts: facts_by_case[*case].clone(),
        })
        .collect();
    check_attempts_match_ledger(&url, &ledger_runs, &[]).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => tsk_01_isolated,
        SharedAsync => tsk_01_shared_async,
        SharedThread => tsk_01_shared_thread,
    ]
);
