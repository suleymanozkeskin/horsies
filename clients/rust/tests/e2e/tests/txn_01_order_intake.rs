//! Scenario TXN-01: order intake in the application's own transaction.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    CallAnswer, Client, DeferredSendKeyed, DurableRunRef, GraphRunRef, KeyedSendOutcome, NoError,
    Once, RunEndKind, RunEnded, SendHeld, SentOnCommit, SignalDelivery, SignalHeld, SignalOutcome,
    StartHeld, StartOutcome, TaskRunRef, TaskRunStatus, WorkflowRunEvent,
};
use horsies_e2e::harness::{Scenario, producer, wait_for_workers, when_range_open};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, BodyKey, EffectSet, SignalResolution, body_key, completed_text,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::obs_ver_helpers::check_fresh_app_reads;
use horsies_e2e::programs::intake::{self as program, Done, OrderRef};
use horsies_e2e::scenario_per_mode;
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::wrk_txn_helpers::{
    answer_of, assert_call_not_committed, assert_no_run, wait_for_task_end,
};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

type KeyedSendHeld = SendHeld<
    TaskRunRef<OrderRef, Done, NoError>,
    DeferredSendKeyed<TaskRunRef<OrderRef, Done, NoError>>,
>;

struct Placed {
    order_id: String,
    sent: SentOnCommit<TaskRunRef<OrderRef, Done, NoError>>,
    started: StartHeld<DurableRunRef<OrderRef, Done, NoError>>,
    signalled: SignalHeld<Infallible>,
    invoiced: StartHeld<GraphRunRef<OrderRef, Done>>,
    keyed: KeyedSendHeld,
}

/// One application transaction: the order row, a send, a held start, a held signal to that start, a held start of a
/// graph, a keyed send; then the commit or the rollback of the application.
async fn place_order(app: &Client, url: &str, order_id: &str, commit: bool) -> Placed {
    let (mut pg_client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .expect("connect to the scenario database");
    let connection_task = tokio::spawn(async move {
        let _ended = connection.await;
    });
    let mut pg_tx = pg_client
        .transaction()
        .await
        .expect("begin the order transaction");
    let (sent, started, signalled, invoiced, keyed) = {
        let mut tx = app.transaction(&mut pg_tx);
        let _rows = horsies::CallerConnection::execute(
            tx.connection(),
            "INSERT INTO e2e_orders (order_id) VALUES ($1)",
            &[order_id],
        )
        .await
        .expect("insert the order row");
        let reference = OrderRef {
            order_id: order_id.to_owned(),
        };
        let sent = tx
            .send(program::confirm_email_call(reference.clone()))
            .await
            .expect("the send confirm_email");
        let started = tx
            .start(program::fulfil_call(reference.clone()))
            .await
            .expect("the held start fulfil");
        let signalled = tx
            .signal(
                &started.run,
                program::PAID
                    .with(program::Paid {
                        amount_cents: 1_000,
                    })
                    .match_key(order_id),
            )
            .await
            .expect("the held signal Paid");
        let invoiced = tx
            .start(program::invoice_call(reference.clone()))
            .await
            .expect("the held start invoice");
        let keyed = tx
            .send_keyed(
                program::send_receipt_call(reference),
                Once::keep(format!("receipt-{order_id}"), Duration::from_secs(60 * 60)),
            )
            .await
            .expect("the held keyed send send_receipt");
        (sent, started, signalled, invoiced, keyed)
    };
    if commit {
        pg_tx.commit().await.expect("commit the order transaction");
    } else {
        pg_tx
            .rollback()
            .await
            .expect("rollback the order transaction");
    }
    drop(pg_client);
    connection_task.abort();
    Placed {
        order_id: order_id.to_owned(),
        sent,
        started,
        signalled,
        invoiced,
        keyed,
    }
}

async fn scenario(mode: Mode) {
    let mut scenario = Scenario::start(WORKER, "txn01")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Intake, mode);
    let _worker = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the worker starts");
    let setup = ledger::connect(&url)
        .await
        .expect("the scenario database connection");
    setup
        .batch_execute("CREATE TABLE e2e_orders (order_id text PRIMARY KEY)")
        .await
        .expect("create the e2e_orders table");
    drop(setup);
    let app = producer(program::definitions(mode), &url).expect("the producer");
    wait_for_workers(&app, 1).await;

    // An id range is open once a worker booted; a held start must not meet ID_RANGE_NOT_OPEN.
    let probe_started = when_range_open(async || {
        app.start(program::invoice_call(OrderRef {
            order_id: "probe".to_owned(),
        }))
        .await
    })
    .await;
    let probe = match probe_started {
        StartOutcome::Started(started) => started.run,
        other => panic!("the start of the probe invoice: {other:?}"),
    };
    let committed = place_order(&app, &url, "o1", true).await;
    let rolled_back = place_order(&app, &url, "o2", false).await;

    // The commit: the send is visible at commit; every held call is applied after it, in order.
    let what = "o1: the held start applied";
    let started = match answer_of(
        &app,
        &committed.started.call,
        |answer| matches!(answer, CallAnswer::Resolved(StartOutcome::Started(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(StartOutcome::Started(started)) => started,
        other => panic!("{what}: {other:?}"),
    };
    // guarantee: R07p
    assert_eq!(started.run, committed.started.run, "{what}: {started:?}");
    // guarantee: O15p
    assert!(!started.already_started, "{what}: {started:?}");

    let what = "o1: the held signal applied";
    match answer_of(
        &app,
        &committed.signalled.call,
        |answer| matches!(answer, CallAnswer::Resolved(SignalOutcome::Signaled(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(SignalOutcome::Signaled(_signaled)) => {}
        other => panic!("{what}: {other:?}"),
    }

    let what = "o1: the held graph start applied";
    let invoiced = match answer_of(
        &app,
        &committed.invoiced.call,
        |answer| matches!(answer, CallAnswer::Resolved(StartOutcome::Started(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(StartOutcome::Started(invoiced)) => invoiced,
        other => panic!("{what}: {other:?}"),
    };
    // guarantee: O16p
    assert_eq!(invoiced.run, committed.invoiced.run, "{what}: {invoiced:?}");
    // guarantee: O22p
    assert!(!invoiced.already_started, "{what}: {invoiced:?}");

    let what = "o1: the keyed send applied";
    let keyed = match answer_of(
        &app,
        &committed.keyed.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedSendOutcome::Sent(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedSendOutcome::Sent(keyed)) => keyed,
        other => panic!("{what}: {other:?}"),
    };
    // guarantee: P8-3
    assert_eq!(keyed.run, committed.keyed.run, "{what}: {keyed:?}");
    // guarantee: S21
    assert!(!keyed.already_sent, "{what}: {keyed:?}");

    // Outcomes of the four runs, and the probe run that opened the id range.
    let probe_end = match wait_for_end(&app, &probe, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("the probe invoice did not complete: {failure}"),
    };
    assert_eq!(
        probe_end,
        Done {
            effect: "invoice".to_owned(),
            order_id: "probe".to_owned(),
        },
        "probe invoice"
    );
    invariants::check_workflow_end(
        &app,
        &probe,
        RunEndKind::Completed,
        &completed_text(&probe_end),
    )
    .await;

    let fulfil = committed.started.run.clone();
    let end = match wait_for_end(&app, &fulfil, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("fulfil did not complete: {failure}"),
    };
    let expected = Done {
        effect: "fulfil".to_owned(),
        order_id: "o1".to_owned(),
    };
    assert_eq!(end, expected, "fulfil");
    invariants::check_workflow_end(
        &app,
        &fulfil,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;

    let invoice_end = match wait_for_end(&app, &invoiced.run, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("invoice did not complete: {failure}"),
    };
    let expected = Done {
        effect: "invoice".to_owned(),
        order_id: "o1".to_owned(),
    };
    assert_eq!(invoice_end, expected, "invoice");
    invariants::check_workflow_end(
        &app,
        &invoiced.run,
        RunEndKind::Completed,
        &completed_text(&expected),
    )
    .await;

    let confirm_end = match wait_for_task_end(&app, &committed.sent.run, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("confirm_email did not complete: {failure}"),
    };
    assert_eq!(
        confirm_end,
        Done {
            effect: "confirm".to_owned(),
            order_id: "o1".to_owned(),
        },
        "confirm_email"
    );
    let receipt_end = match wait_for_task_end(&app, &keyed.run, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("send_receipt did not complete: {failure}"),
    };
    assert_eq!(
        receipt_end,
        Done {
            effect: "receipt".to_owned(),
            order_id: "o1".to_owned(),
        },
        "send_receipt"
    );

    for (task_run, subject) in [
        (&committed.sent.run, "confirm_email"),
        (&keyed.run, "send_receipt"),
    ] {
        match app.state(task_run).await {
            Ok(state) => assert!(
                matches!(
                    state.state,
                    TaskRunStatus::Ended(RunEnded {
                        end: RunEndKind::Completed,
                        ..
                    })
                ),
                "{subject}: {state:?}"
            ),
            Err(reason) => panic!("{subject}: {reason}"),
        }
    }
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[
            (probe.clone(), completed_text(&probe_end)),
            (invoiced.run.clone(), completed_text(&invoice_end)),
        ],
    )
    .await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[(fulfil.clone(), completed_text(&end))],
    )
    .await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[
            (committed.sent.run.clone(), completed_text(&confirm_end)),
            (keyed.run.clone(), completed_text(&receipt_end)),
        ],
    )
    .await;

    // The signal was applied after the start, and taken once.
    let events = invariants::history(&app, &fulfil).await;
    let started_at: Vec<usize> = events
        .iter()
        .enumerate()
        .filter_map(|(index, row)| {
            matches!(&row.event, WorkflowRunEvent::Started { .. }).then_some(index)
        })
        .collect();
    let accepted_at: Vec<usize> = events
        .iter()
        .enumerate()
        .filter_map(|(index, row)| {
            matches!(&row.event, WorkflowRunEvent::SignalAccepted { .. }).then_some(index)
        })
        .collect();
    assert!(
        started_at.len() == 1 && accepted_at.len() == 1,
        "{started_at:?}, {accepted_at:?}"
    );
    assert!(
        started_at[0] < accepted_at[0],
        "{started_at:?}, {accepted_at:?}"
    );
    let consumed = events
        .iter()
        .filter(|row| matches!(&row.event, WorkflowRunEvent::SignalConsumed { .. }))
        .count();
    assert_eq!(consumed, 1, "consumed signals");
    let unconsumed = events
        .iter()
        .filter(|row| matches!(&row.event, WorkflowRunEvent::SignalNotConsumedAtEnd { .. }))
        .count();
    assert_eq!(unconsumed, 0, "signals not consumed at the end");
    invariants::check_signals_once(
        &app,
        &fulfil,
        &[(SignalDelivery::Buffered, SignalResolution::Consumed)],
    )
    .await;

    // The rollback: the held calls read CallNotCommitted at once because the caller transaction is aborted.
    // No run, no effect, no row of the rollback exists.
    assert_call_not_committed(&app, &rolled_back.started.call, "o2 started").await;
    assert_call_not_committed(&app, &rolled_back.signalled.call, "o2 signalled").await;
    assert_call_not_committed(&app, &rolled_back.invoiced.call, "o2 invoiced").await;
    assert_call_not_committed(&app, &rolled_back.keyed.call, "o2 keyed").await;
    assert_no_run(&app, &rolled_back.sent.run, "o2 sent").await;
    assert_no_run(&app, &rolled_back.started.run, "o2 started").await;
    assert_no_run(&app, &rolled_back.invoiced.run, "o2 invoiced").await;
    assert_no_run(&app, &rolled_back.keyed.run, "o2 keyed").await;

    let check = ledger::connect(&url)
        .await
        .expect("the order rows connection");
    let rows = check
        .query("SELECT order_id FROM e2e_orders ORDER BY order_id", &[])
        .await
        .expect("read the order rows");
    let order_ids: Vec<String> = rows.iter().map(|row| row.get::<_, String>(0)).collect();
    assert_eq!(
        order_ids,
        vec!["o1".to_owned()],
        "order rows: {order_ids:?}"
    );

    let mut effects = EffectSet::new();
    let _ = effects.insert(
        "confirm".to_owned(),
        ["o1".to_owned()].into_iter().collect(),
    );
    let _ = effects.insert("fulfil".to_owned(), ["o1".to_owned()].into_iter().collect());
    let _ = effects.insert(
        "invoice".to_owned(),
        ["o1".to_owned(), "probe".to_owned()].into_iter().collect(),
    );
    let _ = effects.insert(
        "receipt".to_owned(),
        ["o1".to_owned()].into_iter().collect(),
    );
    invariants::check_effects_once(&url, &effects).await;

    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for (body, key) in [
        ("confirm", "o1"),
        ("fulfil", "o1"),
        ("invoice", "o1"),
        ("invoice", "probe"),
        ("receipt", "o1"),
    ] {
        let _ = expected_starts.insert(body_key(body, key), 1);
    }
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;

    assert_eq!(committed.order_id, "o1");
    assert_eq!(rolled_back.order_id, "o2");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

scenario_per_mode!(
    scenario,
    [SharedAsync => txn_01_order_intake_in_the_applications_own_transaction]
);
