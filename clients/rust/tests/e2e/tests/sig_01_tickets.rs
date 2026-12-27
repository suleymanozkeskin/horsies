//! Scenario SIG-01 (signals): customer replies to support tickets, delivered, buffered, matched by ticket,
//! deduplicated, sent while no worker lives, and left unconsumed at the end.

use std::collections::BTreeMap;
use std::convert::Infallible;

use perennial::{
    AttemptEnd, AttemptFacts, Client, DurableFunction, KeyedSignalOutcome, Origin, RunEndKind,
    SignalDelivery, SignalOutcome, StartOutcome, StepKind, WaitError, WakeUpEndCode,
    WorkflowRunEvent, sets::SignalReason,
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, wait_until, when_range_open};
use perennial_e2e::helpers::{AttemptsOfBody, check_attempts_match_ledger, wait_for_end};
use perennial_e2e::invariants::{
    self, EffectSet, StepAddress, body_key, completed_text, effect_set, task_id,
};
use perennial_e2e::ledger;
use perennial_e2e::liveness::RECOVERY_BOUND;
use perennial_e2e::mix;
use perennial_e2e::obs_ver_helpers::unknown_workflow_run_ref;
use perennial_e2e::programs::tickets::{
    self as program, CUSTOMER_NOTE, CUSTOMER_REPLY, CustomerNote, CustomerReply,
    KEYED_CUSTOMER_NOTE, Notes, NotesIn, REPLIES_PER_TICKET, TakeNotes, TicketIn, TicketRunRef,
    Transcript,
};
use perennial_e2e::scenario_per_mode;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const T1: &str = "T1";
const T2: &str = "T2";
const WAIT_STEP_FIRST: u32 = 2;

fn texts(ticket_id: &str) -> Vec<String> {
    match ticket_id {
        "T1" => ["t1-a", "t1-b", "t1-c", "t1-d"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        "T2" => ["t2-a", "t2-b", "t2-c", "t2-d"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        other => panic!("the scenario has no ticket {other}"),
    }
}

/// The specification of SIG-01, written out from the scenario.
fn expected_effects() -> EffectSet {
    let keys: Vec<String> = [T1, T2]
        .into_iter()
        .flat_map(|ticket_id| {
            (1..=REPLIES_PER_TICKET).map(move |number| format!("{ticket_id}:{number}"))
        })
        .collect();
    let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    effect_set(&[("log_reply", refs.as_slice())])
}

fn expected_body_starts() -> BTreeMap<invariants::BodyKey, usize> {
    let mut map = BTreeMap::new();
    for ticket_id in [T1, T2] {
        let _previous = map.insert(body_key("open", ticket_id), 1);
        for number in 1..=REPLIES_PER_TICKET {
            let key = format!("{ticket_id}:{number}");
            let _previous = map.insert(body_key("log", &key), 1);
        }
    }
    map
}

fn wait_step_number(consumed: u32) -> u32 {
    WAIT_STEP_FIRST + 2 * consumed
}

async fn parked_in_wait(app: &Client, run: &TicketRunRef, consumed: u32) -> bool {
    let number = wait_step_number(consumed);
    let events = invariants::history(app, run).await;
    let opened = events.iter().position(|row| {
        matches!(
            &row.event,
            WorkflowRunEvent::StepRecorded { step, kind, .. }
                if *step == number && *kind == StepKind::WaitForFirst
        )
    });
    let Some(opened) = opened else {
        return false;
    };
    events[opened..].iter().any(|row| {
        matches!(
            &row.event,
            WorkflowRunEvent::WakeUpEnded { ended_how, .. }
                if *ended_how == WakeUpEndCode::ReArmed
        )
    })
}

async fn wait_parked(app: &Client, run: &TicketRunRef, consumed: u32, what: &str) {
    wait_until(
        async || parked_in_wait(app, run, consumed).await.then_some(()),
        RECOVERY_BOUND,
        what,
    )
    .await;
}

fn reply(text: &str, match_key: &str) -> perennial::SignalCall<CustomerReply, Infallible> {
    CUSTOMER_REPLY.with_match_key(
        CustomerReply {
            text: text.to_owned(),
        },
        match_key,
    )
}

/// Send a note, a signal that no wait of a ticket asks for, with the match key of T1: it waits in the buffer.
async fn send_note(app: &Client, run: &TicketRunRef, text: &str) {
    let note = CustomerNote {
        text: text.to_owned(),
    };
    let sent = app
        .signal(run, KEYED_CUSTOMER_NOTE.with_match_key(note, T1))
        .await;
    assert_buffered(&sent, text);
}

async fn send_reply(
    app: &Client,
    run: &TicketRunRef,
    text: &str,
    match_key: &str,
    delivery: SignalDelivery,
) {
    let sent = app
        .signal(
            run,
            CUSTOMER_REPLY.with_match_key(
                CustomerReply {
                    text: text.to_owned(),
                },
                match_key,
            ),
        )
        .await;
    match sent {
        SignalOutcome::Signaled(signaled) => {
            // guarantee: R14p
            assert_eq!(
                signaled.delivery, delivery,
                "reply {text}: delivery {:?}, expected {delivery:?}",
                signaled.delivery
            );
        }
        other => panic!("reply {text}: {other:?}"),
    }
}

async fn send_dedup_reply(
    app: &Client,
    run: &TicketRunRef,
    text: &str,
    match_key: &str,
    delivery: SignalDelivery,
    dedup_key: &str,
) {
    let sent = app
        .signal(
            run,
            CUSTOMER_REPLY
                .with_match_key(
                    CustomerReply {
                        text: text.to_owned(),
                    },
                    match_key,
                )
                .dedup_key(dedup_key),
        )
        .await;
    match sent {
        KeyedSignalOutcome::Signaled(signaled) => {
            // guarantee: R15p
            assert_eq!(
                signaled.delivery, delivery,
                "reply {text}: delivery {:?}, expected {delivery:?}",
                signaled.delivery
            );
        }
        other => panic!("reply {text}: {other:?}"),
    }
}

async fn wait_for_body(url: &str, body: &str, key: &str, what: &str) {
    wait_until(
        async || {
            let starts = match ledger::body_starts(url, Some(body)).await {
                Ok(found) => found,
                Err(error) => panic!("read the starts of {body}: {error}"),
            };
            starts.iter().any(|start| start.key == key).then_some(())
        },
        RECOVERY_BOUND,
        what,
    )
    .await;
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "sig01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Tickets, mode);
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let first_pid = scenario.workers.pid(first);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let killed_worker = live_worker_id(&app, first_pid).await;

    let mut runs: BTreeMap<&str, TicketRunRef> = BTreeMap::new();
    for ticket_id in [T1, T2] {
        let started = when_range_open(async || {
            app.start(program::ticket_call(
                mode,
                TicketIn {
                    ticket_id: ticket_id.to_owned(),
                },
            ))
            .await
        })
        .await;
        match started {
            StartOutcome::Started(started) => {
                let _previous = runs.insert(ticket_id, started.run);
            }
            other => panic!("the start of ticket {ticket_id}: {other:?}"),
        }
    }
    for ticket_id in [T1, T2] {
        wait_for_body(
            &url,
            "open",
            ticket_id,
            &format!("the ticket {ticket_id} standing at its open gate"),
        )
        .await;
    }

    // Signals before the first wait opens are buffered: for T1 two replies in order, each after a note of another signal
    // name (no wait asks for a note), and one reply that carries the match key of T2 (it stays in the buffer of T1: no
    // wait of T1 asks for that key).
    send_note(&app, &runs[T1], "note-1").await;
    send_reply(&app, &runs[T1], &texts(T1)[0], T1, SignalDelivery::Buffered).await;
    send_note(&app, &runs[T1], "note-2").await;
    send_reply(&app, &runs[T1], &texts(T1)[1], T1, SignalDelivery::Buffered).await;
    send_reply(&app, &runs[T1], "for-t2", T2, SignalDelivery::Buffered).await;
    for ticket_id in [T1, T2] {
        ledger::open_gate(&url, &program::open_gate(ticket_id))
            .await
            .expect("an open gate opens");
    }

    // T1 takes its two buffered replies and waits for the third; T2 waits for its first.
    wait_parked(&app, &runs[T1], 2, "T1 waiting for its third reply").await;
    wait_parked(&app, &runs[T2], 0, "T2 waiting for its first reply").await;
    send_reply(
        &app,
        &runs[T2],
        &texts(T2)[0],
        T2,
        SignalDelivery::Delivered,
    )
    .await;
    send_dedup_reply(
        &app,
        &runs[T1],
        &texts(T1)[2],
        T1,
        SignalDelivery::Delivered,
        "dup-c",
    )
    .await;
    send_dedup_reply(
        &app,
        &runs[T1],
        &texts(T1)[2],
        T1,
        SignalDelivery::Duplicate,
        "dup-c",
    )
    .await;
    let conflict = app
        .signal(&runs[T1], reply("other", T1).dedup_key("dup-c"))
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            &conflict,
            KeyedSignalOutcome::NotSignaled(SignalReason::SignalDedupKeyConflict(_))
        ),
        "another payload for the key of a run that waits: {conflict:?}"
    );
    let ghost = app
        .signal(&unknown_workflow_run_ref(), reply("ghost", "ghost"))
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            &ghost,
            SignalOutcome::NotSignaled(SignalReason::RunNotFound(_))
        ),
        "a signal to a run that never was: {ghost:?}"
    );

    // Both tickets wait with no seat (T1 for its fourth reply, T2 for its second): kill the worker tree, and send
    // one reply to each ticket while no worker lives.
    wait_parked(&app, &runs[T1], 3, "T1 waiting for its fourth reply").await;
    wait_parked(&app, &runs[T2], 1, "T2 waiting for its second reply").await;
    let killed_children = scenario
        .workers
        .get(first)
        .descendants()
        .expect("the children of the first worker");
    let _exit = scenario
        .workers
        .get(first)
        .kill_tree()
        .expect("the kill of the first worker");
    // guarantee: D24p
    assert!(
        !scenario
            .workers
            .get(first)
            .alive()
            .expect("poll the killed worker"),
        "the killed worker process is still alive"
    );
    // guarantee: D25p
    assert_eq!(
        scenario
            .workers
            .get(first)
            .leaked_children()
            .expect("the leaked-child scan"),
        Vec::<u32>::new(),
        "children of the killed worker still run: {killed_children:?}"
    );
    send_reply(
        &app,
        &runs[T1],
        &texts(T1)[3],
        T1,
        SignalDelivery::Delivered,
    )
    .await;
    send_reply(
        &app,
        &runs[T2],
        &texts(T2)[1],
        T2,
        SignalDelivery::Delivered,
    )
    .await;
    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_id = live_worker_id(&app, scenario.workers.pid(second)).await;

    // After the recovery T2 takes the reply that waited, then its third and fourth; its fourth log stands at a
    // gate, so two more replies are accepted into the buffer of a ticket that has not ended.
    wait_parked(
        &app,
        &runs[T2],
        2,
        "T2 waiting for its third reply after the recovery",
    )
    .await;
    send_reply(
        &app,
        &runs[T2],
        &texts(T2)[2],
        T2,
        SignalDelivery::Delivered,
    )
    .await;
    wait_parked(&app, &runs[T2], 3, "T2 waiting for its fourth reply").await;
    send_reply(
        &app,
        &runs[T2],
        &texts(T2)[3],
        T2,
        SignalDelivery::Delivered,
    )
    .await;
    wait_for_body(
        &url,
        "log",
        &format!("{T2}:{REPLIES_PER_TICKET}"),
        "the fourth log of T2 at its gate",
    )
    .await;
    send_reply(&app, &runs[T2], "extra-1", T2, SignalDelivery::Buffered).await;
    send_reply(&app, &runs[T2], "extra-2", T2, SignalDelivery::Buffered).await;
    for ticket_id in [T1, T2] {
        ledger::open_gate(&url, &program::last_gate(ticket_id))
            .await
            .expect("a last gate opens");
    }

    let mut ends: BTreeMap<
        &str,
        Result<Transcript, WaitError<program::TicketError, perennial::sets::DurableRunEndReason>>,
    > = BTreeMap::new();
    for (ticket_id, run) in &runs {
        let end = wait_for_end(&app, run, RECOVERY_BOUND).await;
        let _previous = ends.insert(*ticket_id, end);
    }
    let mut transcripts: BTreeMap<&str, Transcript> = BTreeMap::new();
    for ticket_id in [T1, T2] {
        let expected = Transcript {
            ticket_id: ticket_id.to_owned(),
            texts: texts(ticket_id),
        };
        match ends.get(ticket_id) {
            Some(Ok(actual)) => {
                // guarantee: D24p
                // guarantee: R15p
                assert_eq!(actual, &expected, "{ticket_id}: {actual:?}");
            }
            other => panic!("{ticket_id}: {other:?}"),
        }
        let text = completed_text(&expected);
        invariants::check_workflow_end(&app, &runs[ticket_id], RunEndKind::Completed, &text).await;
        let _previous = transcripts.insert(ticket_id, expected);
    }
    let fresh = producer(program::definitions(mode), &url).expect("the fresh producer");
    for ticket_id in [T1, T2] {
        // guarantee: D01p
        assert_eq!(
            invariants::read_text(&fresh, &runs[ticket_id]).await,
            completed_text(&transcripts[ticket_id]),
            "{ticket_id}: a fresh app read another outcome"
        );
    }
    fresh.close().await;

    // Known dedup keys are checked before RunAlreadyEnded; a new key sees RunAlreadyEnded.
    send_dedup_reply(
        &app,
        &runs[T1],
        &texts(T1)[2],
        T1,
        SignalDelivery::Duplicate,
        "dup-c",
    )
    .await;
    let conflict = app
        .signal(&runs[T1], reply("other", T1).dedup_key("dup-c"))
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            &conflict,
            KeyedSignalOutcome::NotSignaled(SignalReason::SignalDedupKeyConflict(_))
        ),
        "another payload for the key of an ended run: {conflict:?}"
    );
    let late = app
        .signal(&runs[T1], reply("late", T1).dedup_key("after-end"))
        .await;
    // guarantee: R14p
    assert!(
        matches!(
            &late,
            KeyedSignalOutcome::NotSignaled(SignalReason::RunAlreadyEnded(_))
        ),
        "a new key for an ended run: {late:?}"
    );

    // signals_once: the accepted signals of each ticket in order; the duplicate wrote no event; the two notes, the
    // reply with the key of the other ticket and the two extra replies end unconsumed.
    let buffered = SignalDelivery::Buffered;
    let delivered = SignalDelivery::Delivered;
    let consumed = invariants::SignalResolution::Consumed;
    let left = invariants::SignalResolution::NotConsumedAtEnd;
    invariants::check_signals_once(
        &app,
        &runs[T1],
        &[
            (buffered, left),
            (buffered, consumed),
            (buffered, left),
            (buffered, consumed),
            (buffered, left),
            (delivered, consumed),
            (delivered, consumed),
        ],
    )
    .await;
    invariants::check_signals_once(
        &app,
        &runs[T2],
        &[
            (delivered, consumed),
            (delivered, consumed),
            (delivered, consumed),
            (delivered, consumed),
            (buffered, left),
            (buffered, left),
        ],
    )
    .await;
    let t1_expected_names = std::collections::BTreeSet::from([
        CUSTOMER_REPLY.name().to_owned(),
        CUSTOMER_NOTE.name().to_owned(),
    ]);
    let t2_expected_names = std::collections::BTreeSet::from([CUSTOMER_REPLY.name().to_owned()]);
    for (ticket_id, left_count, expected_names) in [
        (T1, 3usize, t1_expected_names),
        (T2, 2usize, t2_expected_names),
    ] {
        let events = invariants::history(&app, &runs[ticket_id]).await;
        let consumed_events: Vec<&perennial::HistoryRow> = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::SignalConsumed { .. }))
            .collect();
        assert_eq!(
            consumed_events.len(),
            REPLIES_PER_TICKET as usize,
            "{ticket_id}"
        );
        let left_events: Vec<&perennial::HistoryRow> = events
            .iter()
            .filter(|row| matches!(row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
            .collect();
        assert_eq!(left_events.len(), left_count, "{ticket_id}");
        let accepted_names: std::collections::BTreeSet<String> = events
            .iter()
            .filter_map(|row| match &row.event {
                WorkflowRunEvent::SignalAccepted { signal, .. } => Some(signal.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            accepted_names, expected_names,
            "{ticket_id}: accepted signal names"
        );
        let consumed_names: std::collections::BTreeSet<String> = consumed_events
            .iter()
            .filter_map(|row| match &row.event {
                WorkflowRunEvent::SignalConsumed { signal, .. } => Some(signal.clone()),
                _ => None,
            })
            .collect();
        // guarantee: R15p
        assert_eq!(
            consumed_names,
            std::collections::BTreeSet::from([CUSTOMER_REPLY.name().to_owned()]),
            "{ticket_id}: consumed signal names"
        );
        let left_names: std::collections::BTreeSet<String> = left_events
            .iter()
            .filter_map(|row| match &row.event {
                WorkflowRunEvent::SignalNotConsumedAtEnd { signal, .. } => Some(signal.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            left_names, expected_names,
            "{ticket_id}: unconsumed signal names"
        );
    }

    // effects_once, bodies_bounded, history_matches_effects, no_overlap.
    invariants::check_effects_once(&url, &expected_effects()).await;
    invariants::check_body_starts(&url, &expected_body_starts()).await;
    let mut task_runs: Vec<(perennial::TaskRunId, &'static str, String)> = Vec::new();
    for ticket_id in [T1, T2] {
        let made = invariants::step_run_id(&app, &runs[ticket_id], StepAddress::Number(1))
            .await
            .unwrap_or_else(|| panic!("{ticket_id} step 1 (open) made no run"));
        let id = task_id(made, &format!("{ticket_id} step 1"));
        task_runs.push((id, "open", ticket_id.to_owned()));
        for number in 1..=REPLIES_PER_TICKET {
            let step = 1 + 2 * number;
            let key = format!("{ticket_id}:{number}");
            let made = invariants::step_run_id(&app, &runs[ticket_id], StepAddress::Number(step))
                .await
                .unwrap_or_else(|| panic!("{ticket_id} step {step} (log) made no run"));
            let id = task_id(made, &format!("{ticket_id} step {step}"));
            task_runs.push((id, "log", key));
        }
    }
    let mut log_runs: Vec<AttemptsOfBody> = Vec::new();
    for (id, body, key) in &task_runs {
        let attempts = match *body {
            "open" => invariants::attempts(&app, &program::open_task_ref(id.clone())).await,
            "log" => invariants::attempts(&app, &program::log_task_ref(id.clone())).await,
            other => panic!("the scenario has no task body {other}"),
        };
        if *body == "log" {
            log_runs.push(AttemptsOfBody {
                label: body_key("log", key),
                attempts: attempts.clone(),
            });
        }
        let expected_starts = expected_body_starts()
            .get(&body_key(body, key))
            .copied()
            .unwrap_or_else(|| panic!("{body} {key}: no expected starts"));
        assert_eq!(
            attempts.len(),
            expected_starts,
            "{body} {key}: attempts {attempts:?}"
        );
        for attempt in &attempts {
            match attempt {
                AttemptFacts::Ended(ended) => assert!(
                    matches!(ended.end, AttemptEnd::Completed { .. }),
                    "{body} {key}: {ended:?}"
                ),
                other => panic!("{body} {key}: {other}"),
            }
        }
    }
    check_attempts_match_ledger(&url, &log_runs, &[("log", "log_reply")]).await;
    invariants::check_tokens_grow(&url, "log", &[]).await;

    // crash_traceable: both tickets waited with no seat at the kill, so no wake-up and no attempt was lost.
    for run in runs.values() {
        let _lost = invariants::check_lost_wake_ups_with(
            &app,
            run,
            &killed_worker,
            invariants::LostWakeUpExpectation::allowing_no_loss(),
        )
        .await;
        for row in invariants::history(&app, run).await {
            if let WorkflowRunEvent::WakeUpEnded { ended_how, .. } = row.event {
                assert_ne!(
                    ended_how,
                    WakeUpEndCode::WorkerLost,
                    "a ticket held a seat at the kill: {row:?}"
                );
            }
        }
    }
    invariants::check_origin(&app, &runs[T1], &Origin::SentByCaller).await;
    invariants::check_origin(&app, &runs[T2], &Origin::SentByCaller).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}

scenario_per_mode!(
    scenario,
    [
        Isolated => sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order_isolated,
        SharedAsync => sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order_shared_async,
        SharedThread => sig_01_tickets_take_buffered_matched_deduplicated_and_offline_replies_in_order_shared_thread,
    ]
);

const KEY: &str = "k";

/// What is sent while the ticket opens, in order, and what each wait then takes: the oldest note of its own match key.
/// A reply is older than every note, also with the key of a wait; no wait asks for a reply.
struct NoteCase {
    label: &'static str,
    reply_key: &'static str,
    notes: [(&'static str, Option<&'static str>); 4],
    waits: [Option<&'static str>; 4],
    taken: [&'static str; 4],
}

const NOTE_CASES: [NoteCase; 2] = [
    NoteCase {
        label: "no-key-wait-first",
        reply_key: "other",
        notes: [
            ("keyed-1", Some(KEY)),
            ("plain-1", None),
            ("keyed-2", Some(KEY)),
            ("plain-2", None),
        ],
        waits: [None, Some(KEY), Some(KEY), None],
        taken: ["plain-1", "keyed-1", "keyed-2", "plain-2"],
    },
    NoteCase {
        label: "keyed-wait-first",
        reply_key: KEY,
        notes: [
            ("plain-1", None),
            ("keyed-1", Some(KEY)),
            ("plain-2", None),
            ("keyed-2", Some(KEY)),
        ],
        waits: [Some(KEY), None, None, Some(KEY)],
        taken: ["keyed-1", "plain-1", "plain-2", "keyed-2"],
    },
];

fn assert_buffered<R: std::fmt::Debug>(answer: &SignalOutcome<R>, subject: &str) {
    assert!(
        matches!(answer, SignalOutcome::Signaled(sent) if sent.delivery == SignalDelivery::Buffered),
        "{subject}: {answer:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sig_01_a_wait_takes_the_oldest_signal_of_its_own_name_and_match_key() {
    let mut scenario = Scenario::start(WORKER, "sig01_notes")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::Tickets, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(Mode::SharedAsync), &url).expect("the producer");
    let _worker = live_worker_id(&app, pid).await;
    for case in &NOTE_CASES {
        let label = case.label;
        let run = mix::start_run(&app, || {
            TakeNotes::call(NotesIn {
                ticket_id: label.to_owned(),
                match_keys: case
                    .waits
                    .iter()
                    .map(|key| key.map(str::to_owned))
                    .collect(),
            })
        })
        .await;
        wait_for_body(
            &url,
            "open",
            label,
            &format!("{label}: the ticket standing at its open gate"),
        )
        .await;
        let reply = reply("reply", case.reply_key);
        assert_buffered(&app.signal(&run, reply).await, "the reply");
        for (text, match_key) in case.notes {
            let note = CustomerNote {
                text: text.to_owned(),
            };
            let note = match match_key {
                Some(key) => KEYED_CUSTOMER_NOTE.with_match_key(note, key),
                None => CUSTOMER_NOTE.with(note),
            };
            assert_buffered(&app.signal(&run, note).await, text);
        }
        ledger::open_gate(&url, &program::open_gate(label))
            .await
            .expect("open the ticket");
        let end = wait_for_end(&app, &run, RECOVERY_BOUND).await;
        let taken = Notes {
            texts: case.taken.iter().map(|text| (*text).to_owned()).collect(),
        };
        // guarantee: D24p
        // guarantee: R15p
        assert!(
            matches!(&end, Ok(notes) if *notes == taken),
            "{label}: {end:?}"
        );
        let mut resolved = vec![(
            SignalDelivery::Buffered,
            invariants::SignalResolution::NotConsumedAtEnd,
        )];
        resolved.extend(case.taken.iter().map(|_| {
            (
                SignalDelivery::Buffered,
                invariants::SignalResolution::Consumed,
            )
        }));
        invariants::check_signals_once(&app, &run, &resolved).await;
    }
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("no child process leaked");
}
