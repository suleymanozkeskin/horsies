//! Scenario TSK-01: payment capture on two workers: exponential retries that recover, exhaust, end at once and
//! stop at a deadline; output chunks and published values across attempts; fencing tokens; a start-by deadline that
//! passes behind a queue cap; a begun attempt that outlives its deadline; a wait that times out.

use std::collections::BTreeMap;
use std::time::Duration;

use horsies::{
    AttemptEnd, AttemptFacts, Client, Deadline, Origin, OutputPosition, OutputWaitAnswer,
    PublishedAnswer, Reason, ReasonCode, RunEndKind, SendOutcome, TaskRunState, WaitAnswer,
    WaitError,
};
use horsies_e2e::harness::{
    Scenario, live_worker_id, producer, serving_worker_id, wait_until, when_range_open,
};
use horsies_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger};
use horsies_e2e::invariants::{self, BodyKey, body_key, effect_set};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::mod_helpers::ended_attempt;
use horsies_e2e::programs::capture::{
    self as program, CAPPED_ATTEMPTS, CAPPED_JITTER_ATTEMPTS, CAPPED_MAX_DELAY, CaptureError,
    CaptureIn, Captured, EVERY_ATTEMPT_START_BY, FIRST_ATTEMPT_START_BY, HOLD_GATE, Held, HoldIn,
    JITTER_PERCENT, JITTER_RETRY_BASE, OUTLIVES_START_BY, PROGRESS, RETRY_ATTEMPTS, RETRY_BASE,
    STREAM_GATE,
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
    let _first_id = serving_worker_id(&app, first_pid).await;
    let _second_id = serving_worker_id(&app, second_pid).await;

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
            Some(Deadline::first_attempt_start_by(OUTLIVES_START_BY)),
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
        TaskRunState::Ended(ended) => assert_eq!(ended.end, RunEndKind::Completed),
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
            TaskRunState::Ended(end) => assert_eq!(end.end, RunEndKind::Failed, "{case}"),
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

/// For each task run with a superseded attempt: the stored seconds from the end of each such attempt to the time that
/// its retry became claimable, in attempt order.
async fn retry_delays(url: &str) -> Vec<Vec<f64>> {
    let client = match ledger::connect(url).await {
        Ok(client) => client,
        Err(error) => panic!("connect for the retry delays: {error}"),
    };
    let rows = match client
        .query(
            "SELECT task_run_id::text, extract(epoch FROM retry_due_at - ended_at)::float8 \
             FROM horsies.horsies_task_run_superseded_attempts ORDER BY task_run_id, attempt",
            &[],
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => panic!("read the retry delays: {error}"),
    };
    let mut delays: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for row in rows {
        delays
            .entry(row.get::<_, String>(0))
            .or_default()
            .push(row.get::<_, f64>(1));
    }
    delays.into_values().collect()
}

/// The delays of the runs that used all `attempts` attempts: one delay before each retry.
fn runs_of(delays: &[Vec<f64>], attempts: u32) -> Vec<&Vec<f64>> {
    delays
        .iter()
        .filter(|run| run.len() == attempts as usize - 1)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tsk_01_retry_delays_stay_in_the_jitter_band_and_at_the_maximum_and_a_recorded_attempt_does_not_change()
 {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "tsk01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::Capture, mode), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, pid).await;

    let send =
        async |call: horsies::TaskCall<CaptureIn, Captured, CaptureError>| match when_range_open(
            async || app.send(call.clone()).await,
        )
        .await
        {
            SendOutcome::Sent(sent) => sent.run,
            other => panic!("the send: {other:?}"),
        };
    let input = |name: String| CaptureIn {
        r#ref: name,
        case: "exhausts".to_owned(),
    };

    let capped = send(program::shared_async::capture_capped_call(input(
        "capped".to_owned(),
    )))
    .await;
    let mut jittered = Vec::new();
    for number in 0..6 {
        let call = program::shared_async::capture_jitter_call(input(format!("jitter-{number}")));
        jittered.push(send(call).await);
    }
    let first_two = wait_until(
        async || {
            let ended: Vec<AttemptFacts> = invariants::attempts(&app, &capped)
                .await
                .into_iter()
                .filter(|attempt| matches!(attempt, AttemptFacts::Ended(_)))
                .collect();
            (ended.len() >= 2).then(|| ended[..2].to_vec())
        },
        STEP_BOUND,
        "two ended attempts of the capped run",
    )
    .await;
    let mut capped_jittered = Vec::new();
    for number in 0..6 {
        let call = program::shared_async::capture_capped_jitter_call(input(format!(
            "capped-jitter-{number}"
        )));
        capped_jittered.push(send(call).await);
    }
    for run in std::iter::once(&capped)
        .chain(&jittered)
        .chain(&capped_jittered)
    {
        match app.wait(run, STEP_BOUND * 2).await {
            Err(WaitError::Failed(CaptureError::GatewayBusy { .. })) => {}
            other => panic!("an exhausting run: {other:?}"),
        }
    }
    let last = invariants::attempts(&app, &capped).await;
    assert_eq!(last.len(), CAPPED_ATTEMPTS as usize, "{last:?}");
    // The later attempts and the end of the run left the two recorded attempts as they were.
    // guarantee: R3
    assert_eq!(last[..2], first_two[..], "a recorded attempt changed");

    let delays = retry_delays(&url).await;
    let capped_delays = runs_of(&delays, CAPPED_ATTEMPTS);
    let jitter_delays = runs_of(&delays, RETRY_ATTEMPTS);
    let capped_jitter_delays = runs_of(&delays, CAPPED_JITTER_ATTEMPTS);
    assert!(
        capped_delays.len() == 1 && jitter_delays.len() == jittered.len(),
        "{delays:?}"
    );
    assert_eq!(
        capped_jitter_delays.len(),
        capped_jittered.len(),
        "{delays:?}"
    );
    let maximum = CAPPED_MAX_DELAY.as_secs_f64();
    let base = RETRY_BASE.as_secs_f64();
    let expected: Vec<f64> = (0..CAPPED_ATTEMPTS - 1)
        .map(|doublings| (base * f64::from(1_u32 << doublings)).min(maximum))
        .collect();
    // guarantee: R4
    assert_eq!(*capped_delays[0], expected, "the delays under the maximum");
    let share = f64::from(JITTER_PERCENT) / 100.0;
    let jitter_base = JITTER_RETRY_BASE.as_secs_f64();
    let ratios: Vec<f64> = jitter_delays
        .iter()
        .flat_map(|run| {
            run.iter()
                .zip(0_u32..)
                .map(|(seconds, doublings)| seconds / (jitter_base * f64::from(1_u32 << doublings)))
        })
        .collect();
    // guarantee: R4
    assert!(
        ratios
            .iter()
            .all(|ratio| (1.0 - share..=1.0 + share).contains(ratio)),
        "a delay outside the jitter band: {ratios:?}"
    );
    let lowest = ratios.iter().copied().fold(f64::INFINITY, f64::min);
    let highest = ratios.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    // 18 uniform draws over a band of width 1.0 lie within 0.1 of each other with a chance below 1 in 10**15.
    // guarantee: R4
    assert!(
        highest - lowest > 0.1,
        "the jitter does not vary: {ratios:?}"
    );
    // The maximum limits the delay with its jitter. From the second retry on, the delay before the jitter is the
    // maximum: each delay lies in the part of the band that is not above the maximum.
    let at_maximum: Vec<f64> = capped_jitter_delays
        .iter()
        .flat_map(|run| run.iter().skip(1).copied())
        .collect();
    // guarantee: R4
    assert!(
        at_maximum
            .iter()
            .all(|seconds| ((1.0 - share) * maximum..=maximum).contains(seconds)),
        "a delay above the maximum or below the band: {at_maximum:?}"
    );
    // The delays at the maximum still spread: 24 uniform draws over a band of 1 s lie within 0.1 s of each other with
    // a chance below 1 in 10**20.
    let shortest = at_maximum.iter().copied().fold(f64::INFINITY, f64::min);
    let longest = at_maximum.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    // guarantee: R4
    assert!(
        longest - shortest > 0.1,
        "the jitter does not vary at the maximum: {at_maximum:?}"
    );
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

async fn output_while_running(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "tsk01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::Capture, mode), "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, pid).await;

    let call = program::stream_call(
        mode,
        HoldIn {
            r#ref: "stream".to_owned(),
        },
    );
    let run = match when_range_open(async || app.send(call.clone()).await).await {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the stream send: {other:?}"),
    };
    wait_until(
        async || {
            (!invariants::ledger_starts(&url, Some("stream"))
                .await
                .is_empty())
            .then_some(())
        },
        STEP_BOUND,
        "the stream body at its gate after chunk 1",
    )
    .await;
    let read = app.wait_output(&run, None, STEP_BOUND).await;
    let read_data: Option<Vec<Vec<u8>>> = match &read {
        Ok(OutputWaitAnswer::OutputRead { chunks, .. }) => {
            Some(chunks.iter().map(|chunk| chunk.data.clone()).collect())
        }
        Ok(
            OutputWaitAnswer::OutputCut { .. }
            | OutputWaitAnswer::OutputDone { .. }
            | OutputWaitAnswer::NoOutputYet { .. },
        )
        | Err(_) => None,
    };
    // guarantee: E19p
    assert_eq!(
        read_data,
        Some(vec![program::chunk_text(1, 1)]),
        "the read while the attempt runs: {read:?}"
    );
    let state = app.state(&run).await.expect("the state of the stream run");
    assert!(
        matches!(state.state, TaskRunState::Open(_)),
        "{:?}",
        state.state
    );
    match ledger::open_gate(&url, STREAM_GATE).await {
        Ok(()) => {}
        Err(error) => panic!("open the stream gate: {error}"),
    }
    match app.wait(&run, STEP_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(
            value,
            Held {
                r#ref: "stream".to_owned()
            }
        ),
        other => panic!("the stream end: {other:?}"),
    }
    let after = OutputPosition {
        attempt: 1,
        number: 1,
    };
    match app.wait_output(&run, Some(after), STEP_BOUND).await {
        Ok(OutputWaitAnswer::OutputRead { chunks, .. }) => {
            let data: Vec<Vec<u8>> = chunks.into_iter().map(|chunk| chunk.data).collect();
            assert_eq!(data, vec![program::chunk_text(1, 2)]);
        }
        other => panic!("the read after chunk 1: {other:?}"),
    }
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    output_while_running,
    [
        Isolated => tsk_01_an_output_chunk_is_read_while_its_attempt_runs_isolated,
        SharedAsync => tsk_01_an_output_chunk_is_read_while_its_attempt_runs_shared_async,
        SharedThread => tsk_01_an_output_chunk_is_read_while_its_attempt_runs_shared_thread,
    ]
);
