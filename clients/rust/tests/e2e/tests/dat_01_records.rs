//! Scenario DAT-01: customer records through every edge; a value over the limit is refused.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone, Utc};
use perennial::{
    Client, Reason, ReasonCode, RunEndKind, SendOutcome, StartOutcome, StepError, WaitAnswer,
    WaitError,
    sets::{SendReason, StartReason, TaskRunEndReason},
};
use perennial_e2e::harness::{Scenario, live_worker_id, producer, when_range_open};
use perennial_e2e::invariants::{
    self, BodyKey, StepAddress, body_key, completed_text, effect_set, failed_text,
};
use perennial_e2e::mix_helpers::wait_step_run_id;
use perennial_e2e::programs::records::{
    self as program, Address, BlobIn, BlobOut, Bytes, Channel, Contact, Credit, Customer,
    DataRejected, Decimal, EchoIn, EchoOut, FrozenSet, ImportIn, Interaction, Micros,
    NEAR_LIMIT_MARGIN_BYTES, Rank, RejectIn, ReportOut, STORED_VALUE_LIMIT_BYTES, Scores, Tier,
    Violation,
};
use perennial_e2e::selection::{Mode, Program, Selection};
use uuid::Uuid;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const RUN_BOUND: Duration = Duration::from_secs(60);
const LIMIT: u64 = STORED_VALUE_LIMIT_BYTES;
const STORED_TEXT_OVERHEAD: u64 = 3;

fn uuid(text: &str) -> Uuid {
    Uuid::parse_str(text).expect("a uuid")
}

fn seen_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 18, 9, 30, 0)
        .single()
        .expect("SEEN_AT")
}

fn checked_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 18, 11, 45, 30)
        .single()
        .expect("CHECKED_AT")
        + chrono::Duration::microseconds(123_456)
}

fn joined() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 1, 8, 15, 30)
        .single()
        .expect("JOINED")
        + chrono::Duration::microseconds(654_321)
}

fn full() -> Customer {
    Customer {
        customer_id: uuid("11111111-2222-3333-4444-555555555555"),
        name: "Zo\u{00eb} \"Zed\" \u{00dc}nal \u{1f40e}\n\t\\".to_owned(),
        age: 41,
        balance: Decimal::new("1234.50"),
        credit: Credit(7.25),
        active: true,
        tier: Tier::Gold,
        rank: Rank::High,
        joined: joined(),
        birthday: NaiveDate::from_ymd_opt(1985, 7, 14).expect("a date"),
        call_window: NaiveTime::from_hms_micro_opt(9, 30, 15, 250_000).expect("a time"),
        grace: Micros(2 * 3_600_000_000 + 7),
        avatar: Bytes(vec![0, 1, 2, 254, 255]),
        tags: vec!["vip".to_owned(), "east".to_owned()],
        scores: Scores(vec![9, 3, 5]),
        labels: FrozenSet(["a".to_owned(), "b".to_owned()].into_iter().collect()),
        attributes: BTreeMap::from([("visits".to_owned(), 3), ("refunds".to_owned(), 0)]),
        addresses: vec![
            Address {
                street: "1 Main St".to_owned(),
                city: "Springfield".to_owned(),
                postcode: "12345".to_owned(),
            },
            Address {
                street: "9 Side Rd".to_owned(),
                city: "Shelbyville".to_owned(),
                postcode: "00000".to_owned(),
            },
        ],
        contact: Contact {
            email: "zed@example.test".to_owned(),
            phone: Some("+49 30 1234".to_owned()),
            verified: false,
            labels: vec!["x".to_owned()],
        },
        history: vec![Interaction {
            at: joined(),
            channel: Channel::Phone,
            note: "called".to_owned(),
        }],
        nickname: Some("Zed".to_owned()),
        notes: "n1".to_owned(),
        limit_override: Some(5000),
    }
}

fn sparse() -> Customer {
    Customer {
        customer_id: uuid("99999999-8888-7777-6666-555555555555"),
        name: "plain".to_owned(),
        age: 30,
        balance: Decimal::new("0"),
        credit: Credit(0.0),
        active: false,
        tier: Tier::Silver,
        rank: Rank::Low,
        joined: joined(),
        birthday: NaiveDate::from_ymd_opt(1995, 1, 31).expect("a date"),
        call_window: NaiveTime::from_hms_opt(0, 0, 0).expect("a time"),
        grace: Micros(0),
        avatar: Bytes(Vec::new()),
        tags: Vec::new(),
        scores: Scores(Vec::new()),
        labels: FrozenSet(BTreeSet::new()),
        attributes: BTreeMap::new(),
        addresses: vec![Address {
            street: "2 Elm".to_owned(),
            city: "Capital City".to_owned(),
            postcode: "00000".to_owned(),
        }],
        contact: Contact {
            email: "s@example.test".to_owned(),
            phone: None,
            verified: false,
            labels: Vec::new(),
        },
        history: Vec::new(),
        nickname: None,
        notes: String::new(),
        limit_override: None,
    }
}

fn echo_in() -> EchoIn {
    EchoIn {
        number: -(1_i64 << 40),
        ratio: 7.0,
        text: "Zo\u{00eb} \"Zed\" \u{1f40e}\n\\".to_owned(),
        flag: true,
        numbers: vec![3, 1, 2],
        table: BTreeMap::from([("a".to_owned(), 1), ("b".to_owned(), -2)]),
        pair: [5, 1, 4],
        unique: FrozenSet(["ab".to_owned(), "cd".to_owned()].into_iter().collect()),
        contact: Contact {
            email: "e@example.test".to_owned(),
            phone: None,
            verified: false,
            labels: Vec::new(),
        },
        customer_full: full(),
        customer_sparse: sparse(),
    }
}

fn import_in() -> ImportIn {
    ImportIn {
        echo: echo_in(),
        reject: RejectIn { customer: full() },
    }
}

fn aged(customer: &Customer) -> Customer {
    let balance = match customer.balance.0.as_str() {
        "1234.50" => Decimal::new("1234.60"),
        "0" => Decimal::new("0.10"),
        other => panic!("the scenario has no aged balance for {other}"),
    };
    let mut tags = customer.tags.clone();
    tags.push("seen".to_owned());
    let mut history = customer.history.clone();
    history.push(Interaction {
        at: seen_at(),
        channel: Channel::Mail,
        note: String::new(),
    });
    Customer {
        age: customer.age + 1,
        balance,
        joined: customer.joined + chrono::Duration::days(1),
        grace: Micros(customer.grace.0 + 3_600_000_000),
        tags,
        history,
        notes: format!("{}aged", customer.notes),
        ..customer.clone()
    }
}

fn expected_echo() -> EchoOut {
    EchoOut {
        number: -(1_i64 << 41),
        ratio: 3.5,
        text: "Zo\u{00eb} \"Zed\" \u{1f40e}\n\\!".to_owned(),
        flag: false,
        numbers: vec![2, 1, 3],
        table: BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), -1)]),
        pair: [1, 4, 5],
        unique: FrozenSet(["AB".to_owned(), "CD".to_owned()].into_iter().collect()),
        contact: Contact {
            email: "e@example.test".to_owned(),
            phone: None,
            verified: true,
            labels: vec!["seen".to_owned()],
        },
        customer_full: aged(&full()),
        customer_sparse: aged(&sparse()),
    }
}

fn expected_rejection() -> DataRejected {
    let mut context = BTreeMap::new();
    let _previous = context.insert("scores".to_owned(), vec![9, 3, 5]);
    let _previous = context.insert("empty".to_owned(), Vec::new());
    DataRejected::Rejected {
        customer_id: uuid("11111111-2222-3333-4444-555555555555"),
        tier: Tier::Gold,
        violations: vec![
            Violation {
                field: "balance".to_owned(),
                limit: Decimal::new("1000.50"),
                seen_at: checked_at(),
            },
            Violation {
                field: "age".to_owned(),
                limit: Decimal::new("41"),
                seen_at: checked_at(),
            },
        ],
        context,
        contact: full().contact,
        checked_at: checked_at(),
    }
}

fn expected_report() -> ReportOut {
    ReportOut {
        echoed: expected_echo(),
        rejection: expected_rejection(),
    }
}

fn blob_of(size: usize) -> String {
    let mut text = String::new();
    let mut offset = 0usize;
    while text.len() < size {
        text.push_str(&format!("{offset:08x}"));
        offset += 8;
    }
    text.truncate(size);
    text
}

fn near_limit_blob() -> String {
    blob_of((LIMIT - NEAR_LIMIT_MARGIN_BYTES) as usize)
}

fn check_echo_types(echo: &EchoOut) {
    let _: i64 = echo.number;
    let _: f64 = echo.ratio;
    let _: &String = &echo.text;
    let _: bool = echo.flag;
    let _: &Vec<i64> = &echo.numbers;
    let _: &BTreeMap<String, i64> = &echo.table;
    let _: &[i64; 3] = &echo.pair;
    let _: &FrozenSet = &echo.unique;
    let _: &Contact = &echo.contact;
    for customer in [&echo.customer_full, &echo.customer_sparse] {
        let _: &Uuid = &customer.customer_id;
        let _: &String = &customer.name;
        let _: i64 = customer.age;
        let _: &Decimal = &customer.balance;
        let _: Credit = customer.credit;
        let _: bool = customer.active;
        let _: Tier = customer.tier;
        let _: Rank = customer.rank;
        let _: &DateTime<Utc> = &customer.joined;
        let _: &NaiveDate = &customer.birthday;
        let _: &NaiveTime = &customer.call_window;
        let _: Micros = customer.grace;
        let _: &Bytes = &customer.avatar;
        let _: &Vec<String> = &customer.tags;
        let _: &Scores = &customer.scores;
        let _: &FrozenSet = &customer.labels;
        let _: &BTreeMap<String, i64> = &customer.attributes;
        let _: &Vec<Address> = &customer.addresses;
        let _: &Contact = &customer.contact;
        let _: &Vec<Interaction> = &customer.history;
        let _: &Option<String> = &customer.nickname;
        let _: &String = &customer.notes;
        let _: &Option<i64> = &customer.limit_override;
    }
}

fn is_over_registered_limit_send(outcome: &SendOutcome<program::TextLengthRef>) -> bool {
    match outcome {
        SendOutcome::NotSent(SendReason::DeployError(deploy)) => {
            Reason::code(deploy) == ReasonCode::ValueOverRegisteredLimit
        }
        SendOutcome::NotSent(_) | SendOutcome::Sent(_) | SendOutcome::MaybeSent(_) => false,
    }
}

fn is_over_registered_limit_start(outcome: &StartOutcome<program::BlobRelayRef>) -> bool {
    match outcome {
        StartOutcome::NotStarted(StartReason::DeployError(deploy)) => {
            Reason::code(deploy) == ReasonCode::ValueOverRegisteredLimit
        }
        StartOutcome::NotStarted(_) | StartOutcome::Started(_) | StartOutcome::MaybeStarted(_) => {
            false
        }
    }
}

async fn scenario() -> (Scenario, String, Client, Mode) {
    let mut scenario = Scenario::start(WORKER, "dat01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::Records, mode);
    let worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let worker_pid = scenario.workers.pid(worker);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, worker_pid).await;
    (scenario, url, app, mode)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dat_01_records_cross_every_edge_unchanged_and_a_value_over_the_limit_is_refused() {
    let (scenario, url, app, mode) = scenario().await;

    // Records through the caller, a graph, two child durable functions, eleven steps and a report task.
    let started = when_range_open(async || {
        app.start(program::customer_import_call(mode, import_in()))
            .await
    })
    .await;
    let started = match started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the customer_import start: {other:?}"),
    };
    let end = app.wait(&started, RUN_BOUND).await;
    let report = match end {
        Ok(WaitAnswer::Completed(report)) => report,
        other => panic!("the customer_import end: {other:?}"),
    };
    // guarantee: K4
    assert_eq!(report, expected_report());
    check_echo_types(&report.echoed);
    invariants::check_workflow_end(
        &app,
        &started,
        RunEndKind::Completed,
        &completed_text(&expected_report()),
    )
    .await;
    let read_input = app.input(&started).await.expect("the input read");
    // guarantee: T03p
    assert_eq!(read_input, import_in());

    // The same records at each level that carries them: the graph node, the child run, the step's task run.
    let echo_node = app
        .step(&started, "echo".to_owned(), program::echo_all_definition())
        .await
        .expect("node echo");
    match echo_node.outcome {
        Some(Ok(value)) => {
            // guarantee: W2
            assert_eq!(value, expected_echo())
        }
        other => panic!("node echo outcome: {other:?}"),
    }
    let reject_node = app
        .step(
            &started,
            "reject".to_owned(),
            program::reject_flow_definition(),
        )
        .await
        .expect("node reject");
    match reject_node.outcome {
        Some(Err(StepError::Failed(value))) => {
            // guarantee: E5
            assert_eq!(value, expected_rejection())
        }
        other => panic!("node reject outcome: {other:?}"),
    }
    let reject_run_id = invariants::workflow_id(
        wait_step_run_id(&app, &started, StepAddress::Node("reject"), "node reject").await,
        "node reject",
    );
    let reject_run = program::reject_flow_ref(reject_run_id);
    match app.wait(&reject_run, RUN_BOUND).await {
        Err(WaitError::Failed(value)) => {
            // guarantee: G23
            assert_eq!(value, expected_rejection())
        }
        other => panic!("the reject_flow end: {other:?}"),
    }
    let step_task_id = invariants::task_id(
        wait_step_run_id(&app, &reject_run, StepAddress::Number(1), "step 1").await,
        "step 1",
    );
    let reject_customer = program::reject_customer_ref(step_task_id);
    match app.wait(&reject_customer, RUN_BOUND).await {
        Err(WaitError::Failed(value)) => {
            // guarantee: SC15
            assert_eq!(value, expected_rejection())
        }
        other => panic!("the reject_customer end: {other:?}"),
    }
    invariants::check_workflow_end(
        &app,
        &reject_run,
        RunEndKind::Failed,
        &failed_text(&expected_rejection()),
    )
    .await;

    // A value near the limit goes from the caller to the step and back, through a graph and a child durable.
    let near = near_limit_blob();
    let blob_started = app
        .start(program::blob_relay_call(
            mode,
            BlobIn { blob: near.clone() },
        ))
        .await;
    let blob_started = match blob_started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the blob_relay start: {other:?}"),
    };
    let blob_end = match app.wait(&blob_started, RUN_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("a value {NEAR_LIMIT_MARGIN_BYTES} bytes under the limit: {other:?}"),
    };
    // guarantee: W9
    assert_eq!(blob_end.blob.len(), near.len(), "the relayed blob length");
    assert_eq!(blob_end.blob, near);
    invariants::check_workflow_end(
        &app,
        &blob_started,
        RunEndKind::Completed,
        &completed_text(&BlobOut { blob: near.clone() }),
    )
    .await;

    // A text that stores as exactly the limit is accepted; one byte more is refused and writes nothing.
    let at_limit_len = LIMIT - STORED_TEXT_OVERHEAD;
    let at_limit = app
        .send(program::text_length_call(
            mode,
            "a".repeat(at_limit_len as usize),
        ))
        .await;
    let at_limit = match at_limit {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the at-limit send: {other:?}"),
    };
    let at_limit_end = app.wait(&at_limit, RUN_BOUND).await;
    match at_limit_end {
        Ok(WaitAnswer::Completed(value)) => assert_eq!(value, at_limit_len as i64),
        other => panic!("the at-limit end: {other:?}"),
    }
    let over_send = app
        .send(program::text_length_call(
            mode,
            "a".repeat((at_limit_len + 1) as usize),
        ))
        .await;
    assert!(is_over_registered_limit_send(&over_send), "{over_send:?}");
    let over_start = app
        .start(program::blob_relay_call(
            mode,
            BlobIn {
                blob: "a".repeat(LIMIT as usize),
            },
        ))
        .await;
    assert!(
        is_over_registered_limit_start(&over_start),
        "{over_start:?}"
    );

    // A result that stores as exactly the limit is kept (the byte over the limit is the test below).
    let fits = app
        .send(program::inflate_text_call(mode, at_limit_len as i64))
        .await;
    let fits = match fits {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the fits send: {other:?}"),
    };
    let fits_end = match app.wait(&fits, RUN_BOUND).await {
        Ok(WaitAnswer::Completed(value)) => value,
        other => panic!("the fits end: {other:?}"),
    };
    assert_eq!(fits_end.len() as u64, at_limit_len);

    // effects_once, bodies_bounded: each step ran once; a refused send or start ran nothing.
    let full_id = full().customer_id.to_string();
    let sparse_id = sparse().customer_id.to_string();
    let age_full = format!("age_customer:{full_id}");
    let age_sparse = format!("age_customer:{sparse_id}");
    let length_key = format!("text_length:{at_limit_len}");
    let inflate_key = format!("inflate_text:{at_limit_len}");
    let keys = [
        "double_int",
        "halve_float",
        "exclaim_text",
        "negate_flag",
        "reverse_numbers",
        "bump_table",
        "sort_pair",
        "upper_unique",
        "verify_contact",
        "reject_customer",
        "report",
        "relay_blob",
        age_full.as_str(),
        age_sparse.as_str(),
        length_key.as_str(),
        inflate_key.as_str(),
    ];
    invariants::check_effects_once(&url, &effect_set(&[("step", &keys)])).await;
    let expected_starts: BTreeMap<BodyKey, usize> =
        keys.iter().map(|key| (body_key("step", key), 1)).collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;

    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dat_01_a_task_result_over_the_registered_limit_fails_as_result_too_large() {
    let (scenario, _url, app, mode) = scenario().await;
    let sent = when_range_open(async || {
        app.send(program::inflate_text_call(
            mode,
            (LIMIT - STORED_TEXT_OVERHEAD + 1) as i64,
        ))
        .await
    })
    .await;
    let sent = match sent {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("the oversize send: {other:?}"),
    };
    let ended = app.wait(&sent, RUN_BOUND).await;
    match ended {
        Err(WaitError::NotCompleted(failure)) => {
            assert_eq!(
                Reason::code(&failure.reason),
                ReasonCode::ResultTooLarge,
                "a result of {} stored bytes completed",
                LIMIT + 1
            );
            assert!(
                matches!(failure.reason, TaskRunEndReason::BuiltInFailure(_)),
                "{:?}",
                failure.reason
            );
        }
        other => panic!("the oversize result: {other:?}"),
    }
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
