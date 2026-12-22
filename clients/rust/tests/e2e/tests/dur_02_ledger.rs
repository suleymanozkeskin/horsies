//! Scenario DUR-02 (durable): ledger posting through inline steps and database steps, with a worker killed inside an
//! inline step without retry, inside an inline step that retries a loss, and inside an open database-step transaction; a
//! child process killed inside an inline step; and a connection that breaks inside an open database-step transaction.

use std::collections::{BTreeMap, BTreeSet};

use horsies::{
    AttemptEnd, AttemptFacts, BuiltInCode, ChildProcessExitKind, Client, EndedBy, HistoryRow,
    HorsiesError, Origin, PageRequest, Reason, RunEndKind, RunFilter, RunId, RunSummary,
    StartOutcome, StepError, StepKind, TaskRunId, TaskRunQueue, TaskRunState, TaskRunStatus,
    Timestamp, WakeUpEndCode, WorkerId, WorkflowRunEvent,
};
use horsies_core::text_forms::TaskRunIdText;
use horsies_e2e::harness::{
    Scenario, live_worker_id, producer, try_wait_until, wait_until, when_range_open,
};
use horsies_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use horsies_e2e::invariants::{
    self, BodyKey, PAGE_SIZE, StepAddress, body_key, completed_text, effect_set, task_id,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::{RECOVERY_BOUND, STEP_BOUND, WAKE_UP_CRASH_LIMIT};
use horsies_e2e::lost_sessions::{HeldWrites, end_session};
use horsies_e2e::mix;
use horsies_e2e::programs::ledger_posting::{
    self as program, CreditRow, FeeServiceBusy, GATE_POST_ENTRY, GATE_SEAL, GATE_SIGN, GATE_STAMP,
    LINGER, POST_ENTRY_OPEN, Posted, PostingRef, SEAL_WAKE_UP, Sealed, TRANSFER_OPEN, TransferIn,
    Transferred, transfer_gate,
};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::sch_helpers::pass_database_time;
use horsies_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const ENTRY: &str = "p1";

fn expected_posted() -> Posted {
    Posted {
        entry_id: ENTRY.to_owned(),
        fee: "COMPLETED Fee".to_owned(),
        fx: "COMPLETED FxQuote".to_owned(),
        limits: "FEE_SERVICE_BUSY".to_owned(),
        sign: "ATTEMPT_LOST_WITH_WORKER".to_owned(),
        stamp: "COMPLETED Stamped".to_owned(),
        entry: "COMPLETED EntryPosted".to_owned(),
        reject: "ENTRY_REJECTED".to_owned(),
        flaky: "COMPLETED EntryFlaked".to_owned(),
        bad: "UNHANDLED_EXCEPTION".to_owned(),
    }
}

fn expected_body_starts() -> BTreeMap<BodyKey, usize> {
    [
        ("compute_fee", ENTRY, 3),
        ("quote_fx", ENTRY, 2),
        ("check_limits", ENTRY, 2),
        ("sign", ENTRY, 1),
        ("stamp", ENTRY, 2),
        ("notify", ENTRY, 1),
        ("reconcile", ENTRY, 1),
        (POST_ENTRY_OPEN, ENTRY, 2),
    ]
    .into_iter()
    .map(|(body, key, count)| (body_key(body, key), count))
    .collect()
}

fn expected_db_step_starts() -> BTreeMap<String, i64> {
    [
        ("post_entry", 2),
        ("reject_entry", 1),
        ("flaky_entry", 2),
        ("bad_entry", 1),
    ]
    .into_iter()
    .map(|(body, count)| (body.to_owned(), count))
    .collect()
}

fn expected_rows() -> Vec<(String, String, i32)> {
    vec![
        (ENTRY.to_owned(), "flaky".to_owned(), 2),
        (ENTRY.to_owned(), "post".to_owned(), 2),
    ]
}

async fn wait_for_body(
    app: &Client,
    url: &str,
    body: &str,
    count: usize,
    what: &str,
) -> Vec<ledger::BodyStart> {
    let _ = app;
    wait_until(
        async || {
            let starts = invariants::ledger_starts(url, Some(body)).await;
            (starts.len() >= count).then_some(starts)
        },
        RECOVERY_BOUND,
        what,
    )
    .await
}

fn check_attempt_end(attempt: &AttemptFacts, expected_code: Option<&str>, subject: &str) {
    match attempt {
        AttemptFacts::Ended(ended) => match (expected_code, &ended.end) {
            (None, AttemptEnd::Completed { .. }) => {}
            (Some(code), AttemptEnd::Failed { error, .. }) => {
                // guarantee: D06p
                assert_eq!(error.code, code, "{subject}: {ended:?}");
            }
            _ => panic!("{subject}: unexpected attempt end {ended:?}"),
        },
        other => panic!("{subject}: unexpected attempt {other}"),
    }
}

async fn attempts_of_step(app: &Client, name: &str, id: horsies::TaskRunId) -> Vec<AttemptFacts> {
    match name {
        "compute_fee" => invariants::attempts(app, &program::compute_fee_ref(id)).await,
        "quote_fx" => invariants::attempts(app, &program::quote_fx_ref(id)).await,
        "check_limits" => invariants::attempts(app, &program::check_limits_ref(id)).await,
        "sign" => invariants::attempts(app, &program::sign_ref(id)).await,
        "stamp" => invariants::attempts(app, &program::stamp_ref(id)).await,
        "post_entry" => invariants::attempts(app, &program::post_entry_ref(id)).await,
        "reject_entry" => invariants::attempts(app, &program::reject_entry_ref(id)).await,
        "flaky_entry" => invariants::attempts(app, &program::flaky_entry_ref(id)).await,
        "bad_entry" => invariants::attempts(app, &program::bad_entry_ref(id)).await,
        other => panic!("the posting has no step named {other}"),
    }
}

async fn step_task_state(app: &Client, name: &str, id: horsies::TaskRunId) -> TaskRunState {
    let state = match name {
        "compute_fee" => app.state(&program::compute_fee_ref(id)).await,
        "quote_fx" => app.state(&program::quote_fx_ref(id)).await,
        "check_limits" => app.state(&program::check_limits_ref(id)).await,
        "sign" => app.state(&program::sign_ref(id)).await,
        "stamp" => app.state(&program::stamp_ref(id)).await,
        "post_entry" => app.state(&program::post_entry_ref(id)).await,
        "reject_entry" => app.state(&program::reject_entry_ref(id)).await,
        "flaky_entry" => app.state(&program::flaky_entry_ref(id)).await,
        "bad_entry" => app.state(&program::bad_entry_ref(id)).await,
        other => panic!("the posting has no step named {other}"),
    };
    match state {
        Ok(found) => found,
        Err(reason) => panic!("{name}: {reason}"),
    }
}

/// How an ended attempt says that it ended: its built-in code, and the exit of its child process.
type EndFacts = (
    Option<BuiltInCode>,
    Option<ChildProcessExitKind>,
    Option<i32>,
);

/// The end facts of a body that returned a value or a declared error: no built-in code, and its process did not exit.
const BODY_ENDED: EndFacts = (None, None, None);

/// The end facts of an attempt whose worker died: no process was left to see how the child process ended.
const LOST_WITH_WORKER: EndFacts = (Some(BuiltInCode::AttemptLostWithWorker), None, None);

fn end_facts(attempt: &AttemptFacts) -> EndFacts {
    match attempt {
        AttemptFacts::Ended(ended) => (ended.ended_how, ended.exit_kind, ended.exit_value),
        other => panic!("the attempt is not ended: {other:?}"),
    }
}

/// The wake-up generation that each ended attempt of a step's task run recorded, by attempt number.
async fn attempt_generations(url: &str, run: &TaskRunId) -> BTreeMap<i32, i64> {
    let text = run.to_string();
    let parsed = TaskRunIdText::parse(&text)
        .unwrap_or_else(|error| panic!("the run id text {text:?} does not parse: {error:?}"));
    program::attempt_generations(url, &parsed.0.to_string()).await
}

/// One ended wake-up of a run.
#[derive(Debug, Clone, PartialEq)]
struct EndedWakeUp {
    began_at: Timestamp,
    ended_at: Timestamp,
    generation: i64,
    worker: WorkerId,
}

impl EndedWakeUp {
    fn was_running_at(&self, time: Timestamp) -> bool {
        self.began_at <= time && time <= self.ended_at
    }
}

/// The ended wake-ups of a run in the order of their begin.
fn ended_wake_ups(rows: &[HistoryRow]) -> Vec<EndedWakeUp> {
    let mut found: Vec<EndedWakeUp> = rows
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded {
                began_at,
                ended_at,
                generation,
                worker,
                ..
            } => Some(EndedWakeUp {
                began_at: *began_at,
                ended_at: *ended_at,
                generation: i64::try_from(*generation).expect("a generation fits i64"),
                worker: worker.clone(),
            }),
            _ => None,
        })
        .collect();
    found.sort_by_key(|wake_up| wake_up.began_at);
    found
}

/// The wake-ups of the run that were running when the attempt began (they never overlap: one at the most).
fn wake_ups_around(attempt: &AttemptFacts, wake_ups: &[EndedWakeUp]) -> Vec<EndedWakeUp> {
    wake_ups
        .iter()
        .filter(|wake_up| {
            attempt
                .began_at()
                .is_some_and(|began_at| wake_up.was_running_at(began_at))
        })
        .cloned()
        .collect()
}

fn attempt_ended_at(attempt: &AttemptFacts) -> horsies::Timestamp {
    match attempt {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::Completed { ended_at }
            | AttemptEnd::Failed { ended_at, .. }
            | AttemptEnd::EndedByHorsies { ended_at, .. }
            | AttemptEnd::Cancelled { ended_at, .. } => *ended_at,
        },
        other => panic!("attempt is not ended: {other:?}"),
    }
}

fn describe_step_outcome<T, E: HorsiesError>(
    outcome: &Result<T, StepError<E, horsies::NodeEndReason>>,
    type_name: &str,
) -> String {
    match outcome {
        Ok(_) => format!("COMPLETED {type_name}"),
        Err(StepError::Failed(error)) => error.code().to_owned(),
        Err(StepError::NotCompleted(not_completed)) => {
            not_completed.reason.code().text().to_owned()
        }
    }
}

macro_rules! check_step_outcome {
    ($app:expr, $run:expr, $number:expr, $definition:expr, $type_name:expr, $expected:expr) => {{
        let step = $app
            .step($run, $number, $definition)
            .await
            .expect("the step read");
        let outcome = step.outcome.expect("the step outcome");
        let text = describe_step_outcome(&outcome, $type_name);
        assert_eq!(text, $expected, "step {} outcome {outcome:?}", $number);
    }};
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_rows(&url).await;
    let selection = Selection::standard(Program::LedgerPosting, mode);
    let w1 = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let w1_pid = scenario.workers.pid(w1);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let id_w1 = live_worker_id(&app, w1_pid).await;
    let started = when_range_open(async || {
        app.start(program::post_ledger_call(
            mode,
            PostingRef {
                entry_id: ENTRY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of post_ledger: {other:?}"),
    };

    // Kill 1: inside the inline step `sign` (no retry).
    let sign_starts = wait_for_body(&app, &url, "sign", 1, "sign standing at its gate").await;
    let mut pids_w1 = scenario
        .workers
        .get(w1)
        .descendants()
        .expect("the children of w1");
    let _inserted = pids_w1.insert(w1_pid);
    let _exit = scenario
        .workers
        .get(w1)
        .kill_tree()
        .expect("the kill of w1");
    let w2 = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let w2_pid = scenario.workers.pid(w2);
    let id_w2 = live_worker_id(&app, w2_pid).await;
    // guarantee: D07p
    assert!(
        pids_w1.contains(&sign_starts[0].pid),
        "sign pid not in killed tree"
    );
    ledger::open_gate(&url, GATE_SIGN)
        .await
        .expect("the sign gate opens");

    // Kill 2: inside the inline step `stamp` (retry on a loss).
    let stamp_starts = wait_for_body(&app, &url, "stamp", 1, "stamp standing at its gate").await;
    let lost_wake_ups_w1 = invariants::check_lost_wake_ups(&app, &run, &id_w1).await;
    assert_eq!(
        lost_wake_ups_w1, 1,
        "kill 1 lost {lost_wake_ups_w1} wake-ups of the run, expected 1"
    );
    let mut pids_w2 = scenario
        .workers
        .get(w2)
        .descendants()
        .expect("the children of w2");
    let _inserted = pids_w2.insert(w2_pid);
    let _exit = scenario
        .workers
        .get(w2)
        .kill_tree()
        .expect("the kill of w2");
    let w3 = scenario
        .workers
        .start(selection, "w3", &[])
        .expect("the third worker starts");
    let w3_pid = scenario.workers.pid(w3);
    let id_w3 = live_worker_id(&app, w3_pid).await;
    // guarantee: D08p
    assert!(
        pids_w2.contains(&stamp_starts[0].pid),
        "stamp pid not in killed tree"
    );
    ledger::open_gate(&url, GATE_STAMP)
        .await
        .expect("the stamp gate opens");

    // Kill 3: inside the open transaction of the database step `post_entry`.
    let open_starts = wait_for_body(
        &app,
        &url,
        POST_ENTRY_OPEN,
        1,
        "post_entry with its transaction open",
    )
    .await;
    let mut pids_w3 = scenario
        .workers
        .get(w3)
        .descendants()
        .expect("the children of w3");
    let _inserted = pids_w3.insert(w3_pid);
    let _exit = scenario
        .workers
        .get(w3)
        .kill_tree()
        .expect("the kill of w3");
    let w4 = scenario
        .workers
        .start(selection, "w4", &[])
        .expect("the fourth worker starts");
    let _id_w4 = live_worker_id(&app, scenario.workers.pid(w4)).await;
    // guarantee: D11p
    assert!(
        pids_w3.contains(&open_starts[0].pid),
        "post_entry pid not in killed tree"
    );
    // guarantee: O05p
    assert_eq!(
        program::ledger_rows(&url).await,
        Vec::<(String, String, i32)>::new(),
        "the killed transaction left a row"
    );
    ledger::open_gate(&url, GATE_POST_ENTRY)
        .await
        .expect("the post_entry gate opens");

    let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
    let expected = expected_posted();
    match end {
        Ok(actual) => {
            // guarantee: O06p
            assert_eq!(actual, expected, "post_ledger end")
        }
        Err(failure) => panic!("post_ledger end: {failure}"),
    }
    invariants::check_workflow_end(
        &app,
        &run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;

    // The step runs: five inline steps and four database steps, in the order of the program.
    let steps = invariants::steps(&app, &run).await;
    let inline_numbers: Vec<u32> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::InlineTask)
        .map(|step| step.number())
        .collect();
    let db_numbers: Vec<u32> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::DatabaseStep)
        .map(|step| step.number())
        .collect();
    // guarantee: O07p
    assert_eq!(inline_numbers.len(), 5, "{inline_numbers:?}");
    // guarantee: O08p
    assert_eq!(db_numbers.len(), 4, "{db_numbers:?}");
    let inline_names = ["compute_fee", "quote_fx", "check_limits", "sign", "stamp"];
    let db_names = ["post_entry", "reject_entry", "flaky_entry", "bad_entry"];
    let mut attempts: BTreeMap<String, Vec<AttemptFacts>> = BTreeMap::new();
    let mut task_ids: BTreeMap<String, horsies::TaskRunId> = BTreeMap::new();
    for (names, numbers) in [
        (inline_names.as_slice(), inline_numbers.as_slice()),
        (db_names.as_slice(), db_numbers.as_slice()),
    ] {
        for (name, number) in names.iter().zip(numbers.iter()) {
            let made = invariants::step_run_id(&app, &run, StepAddress::Number(*number))
                .await
                .unwrap_or_else(|| panic!("step {number} ({name}) made no run"));
            let id = task_id(made, name);
            let _previous = task_ids.insert((*name).to_owned(), id.clone());
            let facts = attempts_of_step(&app, name, id).await;
            let _previous = attempts.insert((*name).to_owned(), facts);
        }
    }
    let inline_number: BTreeMap<&str, u32> = inline_names
        .iter()
        .copied()
        .zip(inline_numbers.iter().copied())
        .collect();
    let db_number: BTreeMap<&str, u32> = db_names
        .iter()
        .copied()
        .zip(db_numbers.iter().copied())
        .collect();
    for (name, facts) in &attempts {
        for attempt in facts {
            match attempt {
                AttemptFacts::Ended(ended) => {
                    let began = ended
                        .began_at
                        .unwrap_or_else(|| panic!("{name}: attempt without began_at: {attempt:?}"));
                    let ended_at = attempt_ended_at(attempt);
                    assert!(
                        ended.claimed_at <= began && began <= ended_at,
                        "{name}: attempt times {attempt:?}"
                    );
                }
                other => panic!("{name}: unexpected attempt {other:?}"),
            }
        }
    }
    for name in inline_names {
        let state = step_task_state(&app, name, task_ids[name].clone()).await;
        // guarantee: D02p
        assert_eq!(
            state.queue,
            TaskRunQueue::InlineStepRun,
            "{name}: {state:?}"
        );
        assert!(
            matches!(state.state, TaskRunStatus::Ended(_)),
            "{name}: {state:?}"
        );
    }
    for name in db_names {
        let state = step_task_state(&app, name, task_ids[name].clone()).await;
        // guarantee: D02p
        assert_eq!(
            state.queue,
            TaskRunQueue::DatabaseStepRun,
            "{name}: {state:?}"
        );
        assert!(
            matches!(state.state, TaskRunStatus::Ended(_)),
            "{name}: {state:?}"
        );
    }
    check_step_outcome!(
        &app,
        &run,
        inline_number["compute_fee"],
        program::compute_fee_definition(),
        "Fee",
        "COMPLETED Fee"
    );
    check_step_outcome!(
        &app,
        &run,
        inline_number["quote_fx"],
        program::quote_fx_definition(),
        "FxQuote",
        "COMPLETED FxQuote"
    );
    check_step_outcome!(
        &app,
        &run,
        inline_number["check_limits"],
        program::check_limits_definition(),
        "LimitsChecked",
        "FEE_SERVICE_BUSY"
    );
    check_step_outcome!(
        &app,
        &run,
        inline_number["sign"],
        program::sign_definition(),
        "Signed",
        "ATTEMPT_LOST_WITH_WORKER"
    );
    check_step_outcome!(
        &app,
        &run,
        inline_number["stamp"],
        program::stamp_definition(),
        "Stamped",
        "COMPLETED Stamped"
    );
    check_step_outcome!(
        &app,
        &run,
        db_number["post_entry"],
        program::post_entry_definition(),
        "EntryPosted",
        "COMPLETED EntryPosted"
    );
    check_step_outcome!(
        &app,
        &run,
        db_number["reject_entry"],
        program::reject_entry_definition(),
        "EntryPosted",
        "ENTRY_REJECTED"
    );
    check_step_outcome!(
        &app,
        &run,
        db_number["flaky_entry"],
        program::flaky_entry_definition(),
        "EntryFlaked",
        "COMPLETED EntryFlaked"
    );
    check_step_outcome!(
        &app,
        &run,
        db_number["bad_entry"],
        program::bad_entry_definition(),
        "EntryPosted",
        "UNHANDLED_EXCEPTION"
    );

    // effects_once, bodies_bounded, no_overlap.
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("fee", &[ENTRY]),
            ("fx", &[ENTRY]),
            ("stamp", &[ENTRY]),
            ("notify", &[ENTRY]),
            ("reconcile", &[ENTRY]),
        ]),
    )
    .await;
    invariants::check_body_starts(&url, &expected_body_starts()).await;
    // guarantee: O11p
    assert_eq!(
        program::db_step_starts(&url).await,
        expected_db_step_starts()
    );
    // guarantee: B49
    assert_eq!(program::ledger_rows(&url).await, expected_rows());
    for body in ["compute_fee", "quote_fx", "check_limits", "stamp"] {
        invariants::check_tokens_grow(&url, body, &[]).await;
    }
    for body in ["compute_fee", "quote_fx", "check_limits", "stamp"] {
        let operation_key = invariants::check_operation_key_stable(&url, body, ENTRY).await;
        // guarantee: D10p
        assert!(!operation_key.is_empty(), "{body}: empty operation key");
    }

    // history_matches_effects: the attempts of each inline step against the ledger.
    let inline_runs: Vec<AttemptsOfBody> = inline_names
        .iter()
        .map(|name| AttemptsOfBody {
            label: body_key(name, ENTRY),
            attempts: attempts[*name].clone(),
        })
        .collect();
    check_attempts_match_ledger(
        &url,
        &inline_runs,
        &[("compute_fee", "fee"), ("quote_fx", "fx")],
    )
    .await;
    let fee = &attempts["compute_fee"];
    // guarantee: RR4
    assert_eq!(fee.len(), 3, "{fee:?}");
    check_attempt_end(&fee[0], Some("FEE_SERVICE_BUSY"), "compute_fee 1");
    check_attempt_end(&fee[1], Some("FEE_SERVICE_BUSY"), "compute_fee 2");
    check_attempt_end(&fee[2], None, "compute_fee 3");
    let fx = &attempts["quote_fx"];
    // guarantee: E16p
    assert_eq!(fx.len(), 2, "{fx:?}");
    check_attempt_end(&fx[0], Some("FX_QUOTE_BUSY"), "quote_fx 1");
    check_attempt_end(&fx[1], None, "quote_fx 2");
    assert_ne!(
        fx[0].claimed_at(),
        fx[1].claimed_at(),
        "the retry of quote_fx is longer than the linger window"
    );
    let fx_first_end = attempt_ended_at(&fx[0]);
    let fx_second_claim = fx[1].claimed_at();
    let fx_events = invariants::history(&app, &run).await;
    let fx_wake_ups: Vec<&horsies::HistoryRow> = fx_events
        .iter()
        .filter(|row| matches!(row.event, WorkflowRunEvent::WakeUpEnded { .. }))
        .collect();
    assert!(
        fx_wake_ups.iter().any(|row| matches!(
            &row.event,
            WorkflowRunEvent::WakeUpEnded {
                ended_how,
                ended_at,
                ..
            } if *ended_how == WakeUpEndCode::Suspended
                && fx_first_end <= *ended_at
                && *ended_at <= fx_second_claim
        )),
        "quote_fx first wake-up did not end SUSPENDED between its two attempts: {fx_wake_ups:?}"
    );
    let limits = &attempts["check_limits"];
    assert_eq!(limits.len(), 2, "{limits:?}");
    check_attempt_end(&limits[0], Some("FEE_SERVICE_BUSY"), "check_limits 1");
    check_attempt_end(&limits[1], Some("FEE_SERVICE_BUSY"), "check_limits 2");
    let limits_step = app
        .step(&run, inline_numbers[2], program::check_limits_definition())
        .await
        .expect("the check_limits step");
    assert!(
        matches!(
            limits_step.outcome,
            Some(Err(StepError::Failed(FeeServiceBusy::FeeServiceBusy { ref entry_id })))
                if entry_id == ENTRY
        ),
        "check_limits outcome: {:?}",
        limits_step.outcome
    );

    // crash_traceable: sign lost on w1; stamp lost once on w2 and completed; post_entry consumed no attempt.
    let sign = &attempts["sign"];
    assert_eq!(sign.len(), 1, "{sign:?}");
    match &sign[0] {
        AttemptFacts::Ended(ended) => {
            assert_eq!(ended.worker, id_w1, "{ended:?}");
            match &ended.end {
                AttemptEnd::EndedByHorsies { code, ended_by, .. } => {
                    assert_eq!(
                        *code,
                        horsies::AttemptEndCode::BuiltIn(BuiltInCode::AttemptLostWithWorker)
                    );
                    assert_eq!(*ended_by, EndedBy::Recovery);
                }
                other => panic!("sign end: {other:?}"),
            }
        }
        other => panic!("sign attempt: {other}"),
    }
    let lost_stamps =
        invariants::check_lost_then_retried(&attempts["stamp"], &id_w2, "stamp", true);
    assert_eq!(lost_stamps, 1, "stamp: {:?}", attempts["stamp"]);
    let post = &attempts["post_entry"];
    assert_eq!(
        post.len(),
        1,
        "a lost database step consumes no attempt: {post:?}"
    );
    check_attempt_end(&post[0], None, "post_entry");
    let reject = &attempts["reject_entry"];
    assert_eq!(reject.len(), 1, "{reject:?}");
    check_attempt_end(&reject[0], Some("ENTRY_REJECTED"), "reject_entry");
    let flaky = &attempts["flaky_entry"];
    assert_eq!(flaky.len(), 2, "{flaky:?}");
    check_attempt_end(&flaky[0], Some("FLAKY_ENTRY"), "flaky_entry 1");
    check_attempt_end(&flaky[1], None, "flaky_entry 2");
    let bad = &attempts["bad_entry"];
    assert_eq!(bad.len(), 1, "{bad:?}");
    match &bad[0] {
        AttemptFacts::Ended(ended) => match &ended.end {
            AttemptEnd::EndedByHorsies { code, .. } => {
                assert_eq!(
                    *code,
                    horsies::AttemptEndCode::BuiltIn(BuiltInCode::UnhandledException),
                    "{ended:?}"
                )
            }
            other => panic!("bad_entry end: {other:?}"),
        },
        other => panic!("bad_entry attempt: {other}"),
    }

    // The attempt list: every attempt that began, by its number, with how it ended.
    let numbers: BTreeMap<&str, Vec<u32>> = attempts
        .iter()
        .map(|(name, facts)| {
            let numbers = facts.iter().map(AttemptFacts::number).collect();
            (name.as_str(), numbers)
        })
        .collect();
    let expected_numbers = BTreeMap::from([
        ("compute_fee", vec![1, 2, 3]),
        ("quote_fx", vec![1, 2]),
        ("check_limits", vec![1, 2]),
        ("sign", vec![1]),
        ("stamp", vec![1, 2]),
        ("post_entry", vec![1]),
        ("reject_entry", vec![1]),
        ("flaky_entry", vec![1, 2]),
        ("bad_entry", vec![1]),
    ]);
    // guarantee: D11p
    assert_eq!(numbers, expected_numbers, "{attempts:?}");
    let inline_ends: BTreeMap<&str, Vec<EndFacts>> = inline_names
        .iter()
        .map(|name| (*name, attempts[*name].iter().map(end_facts).collect()))
        .collect();
    let expected_ends = BTreeMap::from([
        ("compute_fee", vec![BODY_ENDED, BODY_ENDED, BODY_ENDED]),
        ("quote_fx", vec![BODY_ENDED, BODY_ENDED]),
        ("check_limits", vec![BODY_ENDED, BODY_ENDED]),
        ("sign", vec![LOST_WITH_WORKER]),
        ("stamp", vec![LOST_WITH_WORKER, BODY_ENDED]),
    ]);
    // guarantee: D11p
    assert_eq!(
        inline_ends, expected_ends,
        "the attempts do not say how they ended: {attempts:?}"
    );
    for (name, facts) in &attempts {
        invariants::check_attempt_sequence(facts, name);
    }

    // The wake-ups that a kill ended: each is WORKER_LOST on the killed worker, with valid times, and each kill lost
    // exactly one wake-up of the run.
    let mut loss_by_worker: Vec<(horsies::WorkerId, usize)> = Vec::new();
    for row in invariants::history(&app, &run).await {
        if let WorkflowRunEvent::WakeUpEnded {
            ended_how,
            worker,
            began_at,
            ended_at,
            ..
        } = &row.event
            && invariants::is_wake_up_loss(*ended_how)
        {
            assert_eq!(
                *ended_how,
                WakeUpEndCode::WorkerLost,
                "a wake-up loss that is not WORKER_LOST: {row:?}"
            );
            assert!(
                began_at <= ended_at,
                "a wake-up ended before it began: {row:?}"
            );
            assert!(
                *worker == id_w1 || *worker == id_w2 || *worker == id_w3,
                "wake-up lost on {worker}, the killed workers are {id_w1}, {id_w2}, {id_w3}"
            );
            match loss_by_worker.iter_mut().find(|(id, _)| id == worker) {
                Some((_, count)) => *count += 1,
                None => loss_by_worker.push((worker.clone(), 1)),
            }
        }
    }
    for (name, worker) in [("w1", &id_w1), ("w2", &id_w2), ("w3", &id_w3)] {
        let lost = loss_by_worker
            .iter()
            .find(|(id, _)| id == worker)
            .map_or(0, |(_, count)| *count);
        assert_eq!(
            lost, 1,
            "{name} lost {lost} wake-ups of the run, expected 1: {loss_by_worker:?}"
        );
    }

    // The run that the committed transaction of post_entry started: exactly one, completed.
    let reconcile_runs: Vec<RunSummary> = match app
        .ops()
        .list_runs(
            RunFilter::workflow_runs().definition(program::reconcile_definition()),
            PageRequest::first(PAGE_SIZE),
        )
        .await
    {
        Ok(page) => page.items,
        Err(reason) => panic!("list the reconcile runs: {reason}"),
    };
    assert_eq!(reconcile_runs.len(), 1, "{reconcile_runs:?}");
    let reconcile_id = match &reconcile_runs[0] {
        RunSummary::Workflow(row) => row.run.clone(),
        RunSummary::Task(_) => panic!("a reconcile run is no task"),
    };
    let reconcile = program::reconcile_ref(reconcile_id);
    let reconciled = horsies_e2e::programs::ledger_posting::Reconciled {
        entry_id: ENTRY.to_owned(),
    };
    invariants::check_workflow_end(
        &app,
        &reconcile,
        RunEndKind::Completed,
        &completed_text(&reconciled),
    )
    .await;
    let reconcile_origin = Origin::SentByRun {
        run: RunId::Workflow(run.id().clone()),
        step: Some(db_numbers[0]),
    };
    invariants::check_origin(&app, &reconcile, &reconcile_origin).await;
    invariants::check_origin(&app, &run, &Origin::SentByCaller).await;
    let fresh = producer(program::definitions(mode), &url).expect("the fresh app");
    assert_eq!(
        invariants::read_text(&fresh, &run).await,
        invariants::read_text(&app, &run).await,
        "a fresh app read another outcome of post_ledger"
    );
    assert_eq!(
        invariants::read_text(&fresh, &reconcile).await,
        invariants::read_text(&app, &reconcile).await,
        "a fresh app read another outcome of reconcile"
    );
    fresh.close().await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The inline step `seal` stands at its gate. Its child process is killed while the worker lives; the retry runs in a
/// later wake-up. Each attempt names the wake-up that it ran in, and the lost one how its process ended.
async fn inline_seat(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur02seat")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::LedgerPosting, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let started = when_range_open(async || {
        app.start(program::seal_entry_call(
            mode,
            PostingRef {
                entry_id: ENTRY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of seal_entry: {other:?}"),
    };
    let first = wait_for_body(&app, &url, "seal", 1, "seal standing at its gate").await;

    // The wake-up keeps its seat for the inline body, for longer than it waits on its seat for a queued step.
    let past_the_linger =
        chrono::Duration::from_std(LINGER).expect("the linger fits") + chrono::Duration::seconds(1);
    let _now = pass_database_time(
        &app,
        past_the_linger,
        "the inline body standing past the linger time",
    )
    .await;
    let ended_at_the_gate = ended_wake_ups(&invariants::history(&app, &run).await);
    // guarantee: D06p
    assert!(
        ended_at_the_gate.is_empty(),
        "the wake-up ended while its inline body stands: {ended_at_the_gate:?}"
    );

    mix::kill_child(scenario.workers.get(worker), first[0].pid);
    let _both = wait_for_body(&app, &url, "seal", 2, "the retry of seal").await;
    ledger::open_gate(&url, GATE_SEAL)
        .await
        .expect("the gate of seal opens");
    match wait_for_end(&app, &run, RECOVERY_BOUND).await {
        Ok(sealed) => assert_eq!(
            sealed,
            Sealed {
                entry_id: ENTRY.to_owned()
            }
        ),
        Err(failure) => panic!("seal_entry end: {failure}"),
    }
    assert!(
        scenario
            .workers
            .get(worker)
            .alive()
            .expect("read the worker"),
        "the worker died with its child process"
    );

    // Each start of the inline body follows the row that its wake-up wrote right before it, from the same process.
    let rows = invariants::ledger_starts(&url, None).await;
    let seal_rows: Vec<usize> = (0..rows.len())
        .filter(|index| rows[*index].body == "seal")
        .collect();
    let seal_attempts: Vec<u32> = seal_rows.iter().map(|index| rows[*index].attempt).collect();
    assert_eq!(seal_attempts, [1, 2], "{rows:?}");
    for index in seal_rows {
        let before = index.checked_sub(1).map(|before| &rows[before]);
        // guarantee: D06p
        assert!(
            before
                .is_some_and(|before| before.body == SEAL_WAKE_UP && before.pid == rows[index].pid),
            "the inline body did not run in the process of its wake-up: {rows:?}"
        );
    }

    let steps = invariants::steps(&app, &run).await;
    let inline_steps: Vec<u32> = steps
        .iter()
        .filter(|step| step.kind() == StepKind::InlineTask)
        .map(|step| step.number())
        .collect();
    assert_eq!(inline_steps.len(), 1, "{steps:?}");
    let made = invariants::step_run_id(&app, &run, StepAddress::Number(inline_steps[0]))
        .await
        .expect("seal made a run");
    let seal_id = task_id(made, "seal");
    let attempts = invariants::attempts(&app, &program::seal_ref(seal_id.clone())).await;
    // The worker lived on, so both attempts ran on it; the retry ran in another process, after the loss was written.
    invariants::check_tokens_grow_with_keys(
        &url,
        "seal",
        &[],
        &BTreeMap::from([(ENTRY.to_owned(), attempts.clone())]),
    )
    .await;
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    let history = invariants::history(&app, &run).await;
    let _generations = invariants::check_wake_ups_serial(&history, &run);
    let wake_ups = ended_wake_ups(&history);
    let around: Vec<Vec<EndedWakeUp>> = attempts
        .iter()
        .map(|attempt| wake_ups_around(attempt, &wake_ups))
        .collect();
    let workers_around: Vec<Vec<&WorkerId>> = around
        .iter()
        .map(|found| found.iter().map(|wake_up| &wake_up.worker).collect())
        .collect();
    // guarantee: D06p
    assert_eq!(
        workers_around,
        [[&worker_id], [&worker_id]],
        "attempts {attempts:?}, wake-ups {wake_ups:?}"
    );
    assert!(
        attempt_ended_at(&attempts[1]) <= around[1][0].ended_at,
        "attempts {attempts:?}, wake-ups {wake_ups:?}"
    );
    // guarantee: D11p
    assert_eq!(
        attempt_generations(&url, &seal_id).await,
        BTreeMap::from([(1, around[0][0].generation), (2, around[1][0].generation)]),
        "an attempt names another wake-up than its own: {wake_ups:?}"
    );

    // The child process died with seal alone in it, and had run nothing before: seal crashed it.
    let crashed: EndFacts = (
        Some(BuiltInCode::AttemptCrashedItsChildProcess),
        Some(ChildProcessExitKind::OsSignal),
        Some(libc::SIGKILL),
    );
    let ends: Vec<EndFacts> = attempts.iter().map(end_facts).collect();
    // guarantee: D11p
    assert_eq!(ends, [crashed, BODY_ENDED], "{attempts:?}");
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The starts of the step body `transfer` that hold its transaction open: `count`, or fewer after `STEP_BOUND`.
async fn transfer_tries(url: &str, transfer_id: &str, count: usize) -> Vec<ledger::BodyStart> {
    let read = async || {
        let mut starts = invariants::ledger_starts(url, Some(TRANSFER_OPEN)).await;
        starts.retain(|start| start.key == transfer_id);
        starts
    };
    let all = try_wait_until(
        async || {
            let starts = read().await;
            (starts.len() >= count).then_some(starts)
        },
        STEP_BOUND,
    )
    .await;
    match all {
        Some(starts) => starts,
        None => read().await,
    }
}

/// The server ends the session of an open step transaction while the worker lives. In one transfer the error meets the
/// next statement of the body; in the other the body returns, and it meets the write of the step's end.
async fn broken_connection(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur02broken")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_rows(&url).await;
    let worker = scenario
        .workers
        .start(Selection::standard(Program::LedgerPosting, mode), "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let worker_id = live_worker_id(&app, worker_pid).await;
    let mut expected_rows: Vec<(String, String, i32)> = Vec::new();
    for credit in CreditRow::ALL {
        let id = credit.transfer_id();
        let started = when_range_open(async || {
            app.start(program::book_transfer_call(
                mode,
                TransferIn {
                    transfer_id: id.to_owned(),
                    credit,
                },
            ))
            .await
        })
        .await;
        let run = match started {
            StartOutcome::Started(started) => started.run,
            other => panic!("the start of book_transfer {id}: {other:?}"),
        };
        let first = transfer_tries(&url, id, 1).await;
        assert_eq!(first.len(), 1, "{first:?}");
        end_session(&url, program::step_session(&url).await).await;
        assert_eq!(
            sorted_rows(&url).await,
            expected_rows,
            "the broken transaction left a row"
        );
        ledger::open_gate(&url, &transfer_gate(id))
            .await
            .expect("the gate of the transfer opens");

        let both = transfer_tries(&url, id, 2).await;
        let numbers: Vec<u32> = both.iter().map(|start| start.attempt).collect();
        // guarantee: O11p
        assert_eq!(
            numbers,
            [1, 2],
            "{id}: the next wake-up did not run the step again: {both:?}"
        );
        let end = wait_for_end(&app, &run, STEP_BOUND).await;
        let expected = Transferred {
            transfer_id: id.to_owned(),
        };
        // guarantee: O11p
        assert_eq!(end.as_ref().ok(), Some(&expected), "{id}: {end:?}");
        for kind in ["credit", "debit"] {
            expected_rows.push((id.to_owned(), kind.to_owned(), 2));
        }
        expected_rows.sort();
        // guarantee: O11p
        assert_eq!(sorted_rows(&url).await, expected_rows, "{id}: {both:?}");

        // The worker is the same process, and the child process of the broken try is still its child.
        assert_eq!(live_worker_id(&app, worker_pid).await, worker_id);
        let mut pids = scenario
            .workers
            .get(worker)
            .descendants()
            .expect("the children of the worker");
        let _inserted = pids.insert(worker_pid);
        assert!(
            both.iter().all(|start| pids.contains(&start.pid)),
            "{both:?} are not all in {pids:?}"
        );
        let history = invariants::history(&app, &run).await;
        let _generations = invariants::check_wake_ups_serial(&history, &run);
        let wake_ups = ended_wake_ups(&history);
        let workers: Vec<&WorkerId> = wake_ups.iter().map(|wake_up| &wake_up.worker).collect();
        assert_eq!(workers, [&worker_id, &worker_id], "{wake_ups:?}");
        assert!(
            wake_ups[1].was_running_at(both[1].started_at),
            "{both:?}, {wake_ups:?}"
        );

        // The broken try used no attempt; the one attempt is of the second wake-up.
        let made = invariants::step_run_id(&app, &run, StepAddress::Number(1))
            .await
            .expect("the step made a run");
        let step_run = task_id(made, "transfer");
        let attempts = invariants::attempts(&app, &program::transfer_ref(step_run.clone())).await;
        let ends: Vec<(u32, EndFacts)> = attempts
            .iter()
            .map(|attempt| (attempt.number(), end_facts(attempt)))
            .collect();
        assert_eq!(ends, [(1, BODY_ENDED)], "{attempts:?}");
        // guarantee: D11p
        assert_eq!(
            attempt_generations(&url, &step_run).await,
            BTreeMap::from([(1, wake_ups[1].generation)]),
            "an attempt names another wake-up than its own: {wake_ups:?}"
        );
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

/// The write of the step's end waits for a lock that the test holds; then the server ends its session, `lost` times in a
/// row. Each next wake-up runs the step again. No lost connection counts as a crash of the run, and the child process of
/// the broken wake-ups lives on, with every other run that it hosts.
async fn broken_end_write(lost: u32) {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "dur02endwrite")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_rows(&url).await;
    let worker = scenario
        .workers
        .start(Selection::standard(Program::LedgerPosting, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let credit = CreditRow::BeforeTheGate;
    let id = credit.transfer_id();
    let started = when_range_open(async || {
        app.start(program::book_transfer_call(
            mode,
            TransferIn {
                transfer_id: id.to_owned(),
                credit,
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of book_transfer {id}: {other:?}"),
    };
    let first = transfer_tries(&url, id, 1).await;
    assert_eq!(
        first.len(),
        1,
        "the step body did not open its transaction: {first:?}"
    );
    let held = HeldWrites::hold(&url, "horsies_task_run_ends").await;
    ledger::open_gate(&url, &transfer_gate(id))
        .await
        .expect("the gate of the transfer opens");
    for _ in 0..lost {
        held.end_waiting_session("horsies_end_task_run_batch").await;
    }
    held.release().await;

    let wanted = usize::try_from(lost).expect("the count fits usize") + 1;
    let tries = transfer_tries(&url, id, wanted).await;
    let numbers: Vec<u32> = tries.iter().map(|start| start.attempt).collect();
    // guarantee: O11p
    assert_eq!(
        numbers,
        (1..=lost + 1).collect::<Vec<u32>>(),
        "the next wake-up did not run the step again: {tries:?}"
    );
    let end = wait_for_end(&app, &run, STEP_BOUND).await;
    let expected = Transferred {
        transfer_id: id.to_owned(),
    };
    assert_eq!(end.as_ref().ok(), Some(&expected), "{id}: {end:?}");
    let history = invariants::history(&app, &run).await;
    let _generations = invariants::check_wake_ups_serial(&history, &run);
    let exits: Vec<Option<ChildProcessExitKind>> = history
        .iter()
        .filter_map(|row| match &row.event {
            WorkflowRunEvent::WakeUpEnded { exit_kind, .. } => Some(*exit_kind),
            _ => None,
        })
        .collect();
    // guarantee: O11p
    assert_eq!(
        exits,
        vec![None; wanted],
        "a lost connection ended a child process: {history:?}"
    );
    let pids: BTreeSet<u32> = tries.iter().map(|start| start.pid).collect();
    assert_eq!(
        pids.len(),
        1,
        "the tries ran in more than one process: {tries:?}"
    );
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn sorted_rows(url: &str) -> Vec<(String, String, i32)> {
    let mut rows = program::ledger_rows(url).await;
    rows.sort();
    rows
}

async fn retry_repro(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "dur02retry")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_rows(&url).await;
    for gate in [GATE_SIGN, GATE_STAMP, GATE_POST_ENTRY] {
        ledger::open_gate(&url, gate).await.expect("a gate opens");
    }
    let selection = Selection::standard(Program::LedgerPosting, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    let started = when_range_open(async || {
        app.start(program::post_ledger_call(
            mode,
            PostingRef {
                entry_id: ENTRY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of post_ledger: {other:?}"),
    };
    let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
    match end {
        Ok(posted) => {
            assert_eq!(posted.fee, "COMPLETED Fee", "{posted:?}");
            assert_eq!(posted.flaky, "COMPLETED EntryFlaked", "{posted:?}");
        }
        Err(failure) => panic!("post_ledger end: {failure}"),
    }
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

async fn tx_start_repro() {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "dur02tx")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    program::install_rows(&url).await;
    for gate in [GATE_SIGN, GATE_STAMP, GATE_POST_ENTRY] {
        ledger::open_gate(&url, gate).await.expect("a gate opens");
    }
    let selection = Selection::standard(Program::LedgerPosting, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the app");
    let _id = live_worker_id(&app, pid).await;
    let started = when_range_open(async || {
        app.start(program::post_ledger_call(
            mode,
            PostingRef {
                entry_id: ENTRY.to_owned(),
            },
        ))
        .await
    })
    .await;
    let run = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of post_ledger: {other:?}"),
    };
    let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
    match end {
        Ok(posted) => assert_eq!(posted.entry, "COMPLETED EntryPosted", "{posted:?}"),
        Err(failure) => panic!("post_ledger end: {failure}"),
    }
    let reconciles: Vec<RunSummary> = match app
        .ops()
        .list_runs(
            RunFilter::workflow_runs().definition(program::reconcile_definition()),
            PageRequest::first(PAGE_SIZE),
        )
        .await
    {
        Ok(page) => page.items,
        Err(reason) => panic!("list the reconcile runs: {reason}"),
    };
    assert_eq!(reconciles.len(), 1, "reconcile runs: {reconciles:?}");
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => dur_02_ledger_posting_through_inline_and_database_steps_survives_three_kills_isolated,
        SharedAsync => dur_02_ledger_posting_through_inline_and_database_steps_survives_three_kills_shared_async,
        SharedThread => dur_02_ledger_posting_through_inline_and_database_steps_survives_three_kills_shared_thread,
    ]
);

scenario_per_mode!(
    inline_seat,
    [
        Isolated => dur_02_an_inline_attempt_runs_on_the_seat_of_its_wake_up_and_records_how_it_ended_isolated,
        SharedAsync => dur_02_an_inline_attempt_runs_on_the_seat_of_its_wake_up_and_records_how_it_ended_shared_async,
        SharedThread => dur_02_an_inline_attempt_runs_on_the_seat_of_its_wake_up_and_records_how_it_ended_shared_thread,
    ]
);

scenario_per_mode!(
    broken_connection,
    [
        Isolated => dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker_isolated,
        SharedAsync => dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker_shared_async,
        SharedThread => dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker_shared_thread,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up_one_lost()
 {
    broken_end_write(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up_as_many_as_the_crash_limit()
 {
    broken_end_write(WAKE_UP_CRASH_LIMIT).await;
}

scenario_per_mode!(
    retry_repro,
    [
        Isolated => dur_02_repro_inline_and_database_step_retries_follow_the_task_policy_isolated,
        SharedAsync => dur_02_repro_inline_and_database_step_retries_follow_the_task_policy_shared_async,
        SharedThread => dur_02_repro_inline_and_database_step_retries_follow_the_task_policy_shared_thread,
    ]
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dur_02_repro_database_step_starts_a_workflow_in_its_transaction() {
    tx_start_repro().await;
}
