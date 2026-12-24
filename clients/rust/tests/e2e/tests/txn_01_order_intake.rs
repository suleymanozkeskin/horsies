//! Scenario TXN-01: order intake in the application's own transaction.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    CallAnswer, Client, CommandOutcome, DeferredSendKeyed, DeferredStartKeyed, DurableRunRef,
    GraphRunRef, KeyedSendOutcome, KeyedStartOutcome, NoError, Once, Origin, Reason, ReasonCode,
    RunEndKind, RunEnded, RunRef, RunningSteps, SendHeld, SentOnCommit, SignalDelivery, SignalHeld,
    SignalOutcome, StartHeld, StartOutcome, StartedOnCommit, StepKind, TaskRunOpenCode, TaskRunRef,
    TaskRunStatus, WaitError, WorkflowRunEvent, WorkflowRunOpenCode, WorkflowRunStatus,
};
use horsies_e2e::flt_helpers::start_run;
use horsies_e2e::harness::{
    Scenario, WorkerExit, live_worker_id, producer, wait_for_workers, when_range_open,
};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{
    self, BodyKey, EffectSet, SignalResolution, body_key, completed_text, effect_set,
};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::obs_ver_helpers::{check_fresh_app_reads, wait_suspended_in};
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

type KeyedInvoiceHeld =
    StartHeld<GraphRunRef<OrderRef, Done>, DeferredStartKeyed<GraphRunRef<OrderRef, Done>>>;

type KeyedFulfilHeld = StartHeld<
    DurableRunRef<OrderRef, Done, NoError>,
    DeferredStartKeyed<DurableRunRef<OrderRef, Done, NoError>>,
>;

struct Placed {
    order_id: String,
    sent: SentOnCommit<TaskRunRef<OrderRef, Done, NoError>>,
    started: KeyedFulfilHeld,
    signalled: SignalHeld<Infallible>,
    invoiced: StartedOnCommit<GraphRunRef<OrderRef, Done>>,
    keyed: KeyedSendHeld,
}

/// One application transaction: the order row, a send, a held keyed start, a held signal to that start, a start of a
/// graph that the transaction writes, a keyed send; then the commit or the rollback of the application.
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
            .now()
            .send(program::confirm_email_call(reference.clone()))
            .await
            .expect("the send confirm_email");
        let started = tx
            .after_commit()
            .start_keyed(
                program::fulfil_call(reference.clone()),
                Once::keep(format!("fulfil-{order_id}"), Duration::from_secs(60 * 60)),
            )
            .await
            .expect("the held keyed start fulfil");
        let signalled = tx
            .after_commit()
            .signal(
                &started.run,
                program::PAID.with_match_key(
                    program::Paid {
                        amount_cents: 1_000,
                    },
                    order_id,
                ),
            )
            .await
            .expect("the held signal Paid");
        let invoiced = tx
            .now()
            .start(program::invoice_call(reference.clone()))
            .await
            .expect("the start invoice");
        let keyed = tx
            .after_commit()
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

    // An id range is open once a worker booted; a call in a transaction must not meet ID_RANGE_NOT_OPEN.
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

    // The commit: the send and the start with no key are visible at commit; every held call is applied after it, in order.
    let what = "o1: the held start applied";
    let started = match answer_of(
        &app,
        &committed.started.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedStartOutcome::Started(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedStartOutcome::Started(started)) => started,
        other => panic!("{what}: {other:?}"),
    };
    // guarantee: R07p
    assert_eq!(started.run, committed.started.run, "{what}: {started:?}");
    // guarantee: O15p
    assert!(!started.already_started, "{what}: {started:?}");

    // guarantee: O16p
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

    let invoiced = &committed.invoiced;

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

fn order(order_id: &str) -> OrderRef {
    OrderRef {
        order_id: order_id.to_owned(),
    }
}

fn done(effect: &str, order_id: &str) -> Done {
    Done {
        effect: effect.to_owned(),
        order_id: order_id.to_owned(),
    }
}

/// A connection of the application. Its transaction may stay idle while the test calls horsies. (The scenario database
/// ends a transaction that is idle for two seconds.)
async fn application_connection(url: &str) -> tokio_postgres::Client {
    let connection = ledger::connect(url)
        .await
        .expect("the connection of the application");
    connection
        .batch_execute("SET idle_in_transaction_session_timeout = 0")
        .await
        .expect("keep an idle transaction open");
    connection
}

/// No read sees the run of an open caller transaction.
async fn assert_not_committed_yet<R: RunRef>(app: &Client, run: &R, subject: &str) {
    match app.state(run).await {
        Ok(_) => panic!("{subject}: a run is readable before the commit"),
        Err(reason) => assert_eq!(
            reason.code(),
            ReasonCode::RunNotFoundMayStillCommit,
            "{subject}: {reason}"
        ),
    }
}

/// No worker process exists when the application commits, so only the application's own transaction can have made the
/// sent run and the run of the start with no key: both are readable right after the commit, and nothing of the workflow
/// ran. The keyed start of the same transaction is held and not applied. Before the commit no run exists. The next
/// worker applies the held start and runs all three.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_01_a_written_run_is_readable_at_the_commit_and_a_held_start_waits_while_no_worker_runs()
 {
    let mode = Mode::SharedAsync;
    let selection = Selection::standard(Program::Intake, mode);
    let mut scenario = Scenario::start(WORKER, "txn01_no_worker")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let first = scenario
        .workers
        .start(selection, "w1", &[])
        .expect("the first worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _first_id = live_worker_id(&app, scenario.workers.pid(first)).await;

    // The first worker opens the id range of today; a send in a caller transaction needs an open range.
    let probe = start_run(&app, || program::invoice_call(order("probe"))).await;
    let probe_end = wait_for_end(&app, &probe, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("the probe invoice: {failure}"));
    assert_eq!(probe_end, done("invoice", "probe"));

    // The process of the only worker ended, and none of its children is left: nothing can apply a held call.
    let worker = scenario.workers.get(first);
    let exit = worker.terminate().expect("the only worker stops");
    assert_eq!(exit, WorkerExit::Code(0), "{}", worker.log_tail());
    assert!(!worker.alive().expect("poll the only worker"));
    assert_eq!(
        worker.leaked_children().expect("read the process table"),
        Vec::<u32>::new()
    );

    let mut connection = application_connection(&url).await;
    let mut pg_tx = connection
        .transaction()
        .await
        .expect("begin the order transaction");
    let (sent, written, held): (_, _, KeyedInvoiceHeld) = {
        let mut tx = app.transaction(&mut pg_tx);
        let sent = tx
            .now()
            .send(program::confirm_email_call(order("o1")))
            .await
            .expect("the send confirm_email");
        let written = tx
            .now()
            .start(program::invoice_call(order("o1")))
            .await
            .expect("the start invoice");
        let held = tx
            .after_commit()
            .start_keyed(
                program::invoice_call(order("o2")),
                Once::keep("invoice-o2", Duration::from_secs(60 * 60)),
            )
            .await
            .expect("the held keyed start invoice");
        (sent, written, held)
    };
    assert_not_committed_yet(&app, &sent.run, "o1 sent").await;
    assert_not_committed_yet(&app, &written.run, "o1 started").await;
    assert_not_committed_yet(&app, &held.run, "o2 started").await;
    pg_tx.commit().await.expect("commit the order transaction");

    let visible = app.state(&sent.run).await;
    let pending = app.call_answer(&held.call).await;
    // guarantee: O22p
    assert!(
        visible.is_ok(),
        "the sent run is not readable at the commit: {visible:?}"
    );
    let read = visible.expect("the sent run");
    assert!(
        matches!(&read.state, TaskRunStatus::Open(open) if open.code == TaskRunOpenCode::Waiting),
        "{read:?}"
    );
    assert_eq!(read.origin, Origin::SentByCaller, "{read:?}");
    let written_state = app
        .state(&written.run)
        .await
        .expect("the run of the start is readable at the commit");
    assert!(
        matches!(&written_state.state, WorkflowRunStatus::Open(open) if open.code == WorkflowRunOpenCode::Active),
        "{written_state:?}"
    );
    // guarantee: O22p
    assert!(
        matches!(&pending, Ok(CallAnswer::CallNotYetApplied)),
        "the held start before any worker ran: {pending:?}"
    );
    assert_no_run(&app, &held.run, "o2: the held start before any worker ran").await;

    let second = scenario
        .workers
        .start(selection, "w2", &[])
        .expect("the second worker starts");
    let _second_id = live_worker_id(&app, scenario.workers.pid(second)).await;
    let what = "o2: the held start applied";
    let started = match answer_of(
        &app,
        &held.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedStartOutcome::Started(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedStartOutcome::Started(started)) => started,
        other => panic!("{what}: {other:?}"),
    };
    assert_eq!(started.run, held.run, "{what}: {started:?}");
    assert!(!started.already_started, "{what}: {started:?}");
    let sent_end = wait_for_task_end(&app, &sent.run, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("o1 confirm_email: {failure}"));
    assert_eq!(sent_end, done("confirm", "o1"));
    let start_end = wait_for_end(&app, &started.run, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("o2 invoice: {failure}"));
    assert_eq!(start_end, done("invoice", "o2"));
    let written_end = wait_for_end(&app, &written.run, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("o1 invoice: {failure}"));
    assert_eq!(written_end, done("invoice", "o1"));
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[(sent.run.clone(), completed_text(&sent_end))],
    )
    .await;
    check_fresh_app_reads(
        program::definitions(mode),
        &url,
        &[
            (written.run.clone(), completed_text(&written_end)),
            (started.run.clone(), completed_text(&start_end)),
        ],
    )
    .await;
    invariants::check_effects_once(
        &url,
        &effect_set(&[("confirm", &["o1"]), ("invoice", &["probe", "o1", "o2"])]),
    )
    .await;
    let expected_starts: BTreeMap<BodyKey, usize> = [
        ("confirm", "o1"),
        ("invoice", "probe"),
        ("invoice", "o1"),
        ("invoice", "o2"),
    ]
    .into_iter()
    .map(|(body, key)| (body_key(body, key), 1))
    .collect();
    invariants::check_body_starts(&url, &expected_starts).await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

/// The advisory locks that the backend `pid` holds or waits for in a mode that stops another holder. horsies serializes
/// the writers of one run, one key of a run limit and one root start id with such locks.
async fn advisory_locks_not_shared(url: &str, pid: i32) -> Vec<String> {
    let connection = ledger::connect(url)
        .await
        .expect("the connection that reads the locks");
    connection
        .query(
            "SELECT classid || ':' || objid || ' ' || mode FROM pg_locks \
             WHERE pid = $1 AND locktype = 'advisory' AND mode <> 'ShareLock' ORDER BY 1",
            &[&pid],
        )
        .await
        .expect("read the advisory locks")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// How many workflow runs of the database no open transaction has locked: `SKIP LOCKED` passes over the others.
async fn lockable_workflow_runs(url: &str) -> usize {
    ledger::connect(url)
        .await
        .expect("the connection that locks the rows")
        .query(
            "SELECT 1 FROM horsies.horsies_workflow_runs FOR UPDATE SKIP LOCKED",
            &[],
        )
        .await
        .expect("lock the rows of the workflow runs")
        .len()
}

fn paid(order_id: &str) -> horsies::SignalCall<program::Paid, Infallible> {
    program::PAID.with_match_key(program::Paid { amount_cents: 1 }, order_id)
}

/// The application's transaction signals two waiting runs, sends under a key and starts a graph, and stays open. The
/// transaction writes the send and the start, and holds the other calls: it has no lock that stops another writer, and a
/// signal, a cancel and a send with the same key from another connection answer while it is open. After the commit each held call answers what the concurrent
/// commands left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_01_an_open_application_transaction_stops_no_command_on_the_runs_and_the_key_that_it_names()
 {
    let mode = Mode::SharedAsync;
    let mut scenario = Scenario::start(WORKER, "txn01_open_tx")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(Selection::standard(Program::Intake, mode), "w1", &[])
        .expect("the worker starts");
    let app = producer(program::definitions(mode), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;

    let to_signal = start_run(&app, || program::fulfil_call(order("to-signal"))).await;
    let to_cancel = start_run(&app, || program::fulfil_call(order("to-cancel"))).await;
    for (run, order_id) in [(&to_signal, "to-signal"), (&to_cancel, "to-cancel")] {
        let what = format!("{order_id} waits for its Paid signal");
        wait_suspended_in(&app, run, StepKind::WaitForFirst, &what).await;
    }

    let key = Once::keep("receipt-o1", Duration::from_secs(60 * 60));
    let mut connection = application_connection(&url).await;
    let mut pg_tx = connection
        .transaction()
        .await
        .expect("begin the order transaction");
    let backend_pid: i32 = pg_tx
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the backend of the application")
        .get(0);
    let (sent, held_signals, keyed, graph) = {
        let mut tx = app.transaction(&mut pg_tx);
        let sent = tx
            .now()
            .send(program::confirm_email_call(order("o1")))
            .await
            .expect("the send confirm_email");
        let first = tx
            .after_commit()
            .signal(&to_signal, paid("to-signal"))
            .await
            .expect("the held signal to-signal");
        let second = tx
            .after_commit()
            .signal(&to_cancel, paid("to-cancel"))
            .await
            .expect("the held signal to-cancel");
        let keyed = tx
            .after_commit()
            .send_keyed(program::send_receipt_call(order("o1")), key.clone())
            .await
            .expect("the held keyed send send_receipt");
        let graph = tx
            .now()
            .start(program::invoice_call(order("o1")))
            .await
            .expect("the start invoice");
        (sent, [first, second], keyed, graph)
    };

    // The locks of the open transaction, read from another connection.
    let held_alone = advisory_locks_not_shared(&url, backend_pid).await;
    // guarantee: P8-3
    assert!(
        held_alone.is_empty(),
        "the open transaction holds locks that stop other writers: {held_alone:?}"
    );
    // The two waiting runs are the only workflow runs of the database.
    let lockable = lockable_workflow_runs(&url).await;
    // guarantee: P8-3
    assert_eq!(
        lockable, 2,
        "the open transaction locked a row of a waiting run"
    );

    // Another caller's commands on the same runs and the same key, before the commit.
    let signalled = app.signal(&to_signal, paid("to-signal")).await;
    // guarantee: P8-3
    assert!(
        matches!(&signalled, SignalOutcome::Signaled(_)),
        "a signal beside the open transaction: {signalled:?}"
    );
    let cancelled = app
        .cancel(
            &to_cancel,
            RunningSteps::StopRunningSteps,
            "beside a transaction",
        )
        .await;
    assert!(
        matches!(&cancelled, CommandOutcome::Applied { .. }),
        "a cancel beside the open transaction: {cancelled:?}"
    );
    let sent_by_other = app
        .send_keyed(program::send_receipt_call(order("o1")), key)
        .await;
    // guarantee: P8-3
    assert!(
        matches!(&sent_by_other, KeyedSendOutcome::Sent(sent) if !sent.already_sent),
        "a send with the key of the open transaction: {sent_by_other:?}"
    );
    let other = match sent_by_other {
        KeyedSendOutcome::Sent(sent) => sent.run,
        other => panic!("the send of the other caller: {other:?}"),
    };
    let fulfilled = wait_for_end(&app, &to_signal, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("to-signal: {failure}"));
    assert_eq!(fulfilled, done("fulfil", "to-signal"));
    match wait_for_end(&app, &to_cancel, STEP_BOUND).await {
        Err(WaitError::NotCompleted(stopped)) => {
            assert_eq!(stopped.reason.code(), ReasonCode::CancelledByOperator);
        }
        Ok(value) => panic!("to-cancel completed: {value:?}"),
        Err(other) => panic!("to-cancel: {other}"),
    }
    let not_committed = app.call_answer(&keyed.call).await;
    assert!(
        matches!(&not_committed, Ok(CallAnswer::CallNotCommittedYet)),
        "the held keyed send of the open transaction: {not_committed:?}"
    );
    pg_tx.commit().await.expect("commit the order transaction");

    // After the commit: both signals meet an ended run, the keyed send names the run of the other caller.
    for signal in &held_signals {
        let what = "a held signal answered";
        match answer_of(
            &app,
            &signal.call,
            |answer| matches!(answer, CallAnswer::Resolved(SignalOutcome::NotSignaled(_))),
            what,
        )
        .await
        {
            CallAnswer::Resolved(SignalOutcome::NotSignaled(reason)) => {
                assert_eq!(
                    reason.code(),
                    ReasonCode::RunAlreadyEnded,
                    "{what}: {reason:?}"
                );
            }
            other => panic!("{what}: {other:?}"),
        }
    }
    let what = "the held keyed send answered";
    match answer_of(
        &app,
        &keyed.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedSendOutcome::Sent(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedSendOutcome::Sent(replayed)) => {
            assert!(replayed.already_sent, "{what}: {replayed:?}");
            assert_eq!(replayed.run, other, "{what}: {replayed:?}");
        }
        other => panic!("{what}: {other:?}"),
    }
    for (run, effect) in [(&sent.run, "confirm"), (&other, "receipt")] {
        let end = wait_for_task_end(&app, run, STEP_BOUND)
            .await
            .unwrap_or_else(|failure| panic!("o1 {effect}: {failure}"));
        assert_eq!(end, done(effect, "o1"));
    }
    let invoice_end = wait_for_end(&app, &graph.run, STEP_BOUND)
        .await
        .unwrap_or_else(|failure| panic!("o1 invoice: {failure}"));
    assert_eq!(invoice_end, done("invoice", "o1"));
    invariants::check_effects_once(
        &url,
        &effect_set(&[
            ("fulfil", &["to-signal"]),
            ("confirm", &["o1"]),
            ("receipt", &["o1"]),
            ("invoice", &["o1"]),
        ]),
    )
    .await;
    invariants::check_no_stuck_run(&app).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
