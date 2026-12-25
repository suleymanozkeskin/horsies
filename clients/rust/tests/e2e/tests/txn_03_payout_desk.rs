//! Scenario TXN-03 (caller transaction, outbox): a keyed task rerun through the relay of an app database.
//!
//! A held keyed send makes the source run, the relay applies it, and the source refuses. A held keyed rerun of that
//! source makes one new run with the lineage `RerunOf(source)`; the same rerun key committed again in a second
//! application transaction names the first rerun and makes no run. The relay resolves the names of the rerun row (the
//! source task and the key) when it moves the row, so each of these facts is read from the run table, the ledger and
//! the lists, not from the held answer alone.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use horsies::{
    CallAnswer, Client, KeyedRerunOutcome, KeyedSendOutcome, Once, Origin, OutboxInstallOutcome,
    PageRequest, RerunHeld, RunFilter, RunId, RunSummary, SendHeld, WaitError,
};
use horsies_e2e::harness::{Scenario, live_worker_id, wait_until};
use horsies_e2e::invariants::{self, BodyKey, EffectSet, body_key, completed_text, origin_text};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::rerun_desk::{
    self as program, APP_DATABASE_URL_VARIABLE, Paid, PayOutRef, PayoutIn, PayoutRefused,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::wrk_txn_helpers::{answer_of, wait_for_task_end};
use horsies_program_test_support::database::ScratchDatabase;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const REFERENCE: &str = "p1";
const KEEP: Duration = Duration::from_secs(60 * 60);

fn send_key() -> Once {
    Once::keep("payout-p1", KEEP)
}

fn rerun_key() -> Once {
    Once::keep("payout-p1-rerun", KEEP)
}

fn payout() -> PayoutIn {
    PayoutIn {
        reference: REFERENCE.to_owned(),
    }
}

async fn app_scalar(app_url: &str, sql: &str) -> i64 {
    let connection = ledger::connect(app_url)
        .await
        .expect("the app database connection");
    let row = connection
        .query_one(sql, &[])
        .await
        .unwrap_or_else(|cause| panic!("read {sql}: {cause}"));
    row.get(0)
}

async fn outbox_count(app_url: &str) -> i64 {
    app_scalar(app_url, "SELECT count(*) FROM public.horsies_app_outbox").await
}

/// One application transaction on the app database: the payout row and a held keyed send of `pay_out`.
async fn commit_send(
    app: &Client,
    app_url: &str,
) -> SendHeld<PayOutRef, horsies::DeferredSendKeyed<PayOutRef>> {
    let (mut pg_client, connection) = tokio_postgres::connect(app_url, tokio_postgres::NoTls)
        .await
        .expect("connect to the app database");
    let connection_task = tokio::spawn(async move {
        let _ended = connection.await;
    });
    let mut pg_tx = pg_client
        .transaction()
        .await
        .expect("begin the send transaction");
    let held = {
        let mut tx = app.transaction_in(&mut pg_tx, program::PAYOUTS_DATABASE);
        let _rows = horsies::CallerConnection::execute(
            tx.connection(),
            "INSERT INTO e2e_payouts (ref) VALUES ($1)",
            &[REFERENCE],
        )
        .await
        .expect("insert the payout row");
        tx.after_commit()
            .send_keyed(program::pay_out_call(payout()), send_key())
            .await
            .expect("the held keyed send")
    };
    pg_tx.commit().await.expect("commit the send transaction");
    drop(pg_client);
    connection_task.abort();
    held
}

/// One application transaction on the app database: a held keyed rerun of `source` with the one rerun key.
async fn commit_rerun(
    app: &Client,
    app_url: &str,
    source: &PayOutRef,
) -> RerunHeld<PayOutRef, horsies::DeferredRerunKeyed<PayOutRef>> {
    let (mut pg_client, connection) = tokio_postgres::connect(app_url, tokio_postgres::NoTls)
        .await
        .expect("connect to the app database");
    let connection_task = tokio::spawn(async move {
        let _ended = connection.await;
    });
    let mut pg_tx = pg_client
        .transaction()
        .await
        .expect("begin the rerun transaction");
    let held = {
        let mut tx = app.transaction_in(&mut pg_tx, program::PAYOUTS_DATABASE);
        tx.after_commit()
            .rerun_keyed(source, rerun_key(), "the payout was refused")
            .await
            .expect("the held keyed rerun")
    };
    pg_tx.commit().await.expect("commit the rerun transaction");
    drop(pg_client);
    connection_task.abort();
    held
}

async fn scenario_after_install(
    mode: Mode,
    scenario: &mut Scenario,
    app: &Client,
    url: &str,
    app_url: &str,
) {
    let selection = Selection::standard(Program::RerunDesk, mode);
    let relay = scenario
        .workers
        .start(selection, "relay", &[(APP_DATABASE_URL_VARIABLE, app_url)])
        .expect("the relay worker starts");
    let _relay_id = live_worker_id(app, scenario.workers.pid(relay)).await;

    // The held keyed send: the relay makes the run with the id that the held call named; the run refuses.
    let held_send = commit_send(app, app_url).await;
    let what = "the relay applied the keyed send";
    let sent = match answer_of(
        app,
        &held_send.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedSendOutcome::Sent(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedSendOutcome::Sent(sent)) => sent,
        other => panic!("{what}: {other:?}"),
    };
    // guarantee: O16p
    assert!(!sent.already_sent, "{what}: {sent:?}");
    // guarantee: O17p
    assert_eq!(sent.run.id(), held_send.run.id(), "{what}: {sent:?}");
    let source = sent.run;
    match wait_for_task_end(app, &source, STEP_BOUND).await {
        Err(WaitError::Failed(PayoutRefused::PayoutRefused { reference })) => {
            // guarantee: O18p
            assert_eq!(reference, REFERENCE)
        }
        other => panic!("the source end: {other:?}"),
    }
    invariants::check_task_origin(app, &source, &Origin::SentByCaller).await;

    // The held keyed rerun: the relay resolves the source task and the key, and makes one new run.
    let held_rerun = commit_rerun(app, app_url, &source).await;
    let what = "the relay applied the keyed rerun";
    let rerun = match answer_of(
        app,
        &held_rerun.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedRerunOutcome::Rerun(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedRerunOutcome::Rerun(rerun)) => rerun,
        other => panic!("{what}: {other:?}"),
    };
    // guarantee: S4
    assert!(!rerun.already_rerun, "{what}: {rerun:?}");
    assert_eq!(rerun.run.id(), held_rerun.run.id(), "{what}: {rerun:?}");
    let paid = Paid {
        reference: REFERENCE.to_owned(),
    };
    match wait_for_task_end(app, &rerun.run, STEP_BOUND).await {
        Ok(actual) => assert_eq!(actual, paid, "the rerun end"),
        Err(failure) => panic!("the rerun end: {failure:?}"),
    }
    let rerun_origin = Origin::RerunOf {
        source: RunId::Task(source.id().clone()),
    };
    invariants::check_task_origin(app, &rerun.run, &rerun_origin).await;
    let rerun_input = app.input(&rerun.run).await.expect("the rerun input");
    let source_input = app.input(&source).await.expect("the source input");
    assert_eq!(rerun_input, payout(), "the rerun input");
    assert_eq!(source_input, payout(), "the source input");

    // The same rerun key in a second application transaction names the first rerun and makes no run.
    let held_again = commit_rerun(app, app_url, &source).await;
    assert_ne!(
        held_again.run.id(),
        held_rerun.run.id(),
        "a second held call names a run id of its own"
    );
    let what = "the relay applied the repeated rerun";
    let again = match answer_of(
        app,
        &held_again.call,
        |answer| matches!(answer, CallAnswer::Resolved(KeyedRerunOutcome::Rerun(_))),
        what,
    )
    .await
    {
        CallAnswer::Resolved(KeyedRerunOutcome::Rerun(again)) => again,
        other => panic!("{what}: {other:?}"),
    };
    assert!(again.already_rerun, "{what}: {again:?}");
    assert_eq!(again.run.id(), rerun.run.id(), "{what}: {again:?}");
    let outbox_empty = async || (outbox_count(app_url).await == 0).then_some(());
    wait_until(outbox_empty, STEP_BOUND, "the relay emptied the outbox").await;

    let listed = app
        .ops()
        .list_runs(
            RunFilter::reruns_of(&source),
            PageRequest::first(invariants::PAGE_SIZE),
        )
        .await
        .expect("list the reruns of the source");
    let listed: Vec<String> = listed
        .items
        .iter()
        .map(|item| RunSummary::run_id(item).to_string())
        .collect();
    assert_eq!(
        listed,
        vec![RunId::Task(rerun.run.id().clone()).to_string()],
        "the reruns of the source"
    );
    assert_eq!(
        app_scalar(app_url, "SELECT count(*) FROM e2e_payouts").await,
        1,
        "the application transaction of the send committed its payout row"
    );
    let mut origins: Vec<String> = ledger::effects(url)
        .await
        .expect("read the effects")
        .into_iter()
        .filter(|effect| effect.effect == "origin")
        .map(|effect| effect.key)
        .collect();
    origins.sort();
    let mut wanted_origins = vec![
        format!("{REFERENCE}:0:{}", origin_text(&Origin::SentByCaller)),
        format!("{REFERENCE}:1:{}", origin_text(&rerun_origin)),
    ];
    wanted_origins.sort();
    assert_eq!(origins, wanted_origins, "the origins the bodies saw");
    let mut effects = EffectSet::new();
    let _ = effects.insert("payout".to_owned(), BTreeSet::from([REFERENCE.to_owned()]));
    let _ = effects.insert("origin".to_owned(), origins.into_iter().collect());
    invariants::check_effects_once(url, &effects).await;
    let expected_starts: BTreeMap<BodyKey, usize> =
        BTreeMap::from([(body_key("pay_out", REFERENCE), 2)]);
    invariants::check_body_starts(url, &expected_starts).await;
    let repeats = ledger::repeats(url).await.expect("read the repeats");
    assert!(repeats.is_empty(), "repeats: {repeats:?}");

    // outcome_everywhere, last surface: an app made after the end reads the same outcome of every run.
    let fresh = horsies_e2e::harness::producer(program::definitions(mode), url)
        .expect("the fresh producer");
    assert_eq!(
        invariants::read_text(&fresh, &rerun.run).await,
        completed_text(&paid),
        "a fresh app read of the rerun"
    );
    assert_eq!(
        invariants::read_text(&fresh, &source).await,
        invariants::read_text(app, &source).await,
        "a fresh app read of the source"
    );
    fresh.close().await;
    invariants::check_no_stuck_run(app).await;

    let alive = scenario
        .workers
        .get(relay)
        .alive()
        .expect("poll the relay worker");
    if alive {
        let _exit = scenario
            .workers
            .get(relay)
            .terminate()
            .expect("the stop of the relay worker");
    }
}

async fn scenario(mode: Mode) {
    let app_database = ScratchDatabase::create("txn03app")
        .await
        .expect("the app database");
    let app_url = app_database.url().to_owned();
    let setup_connection = ledger::connect(&app_url)
        .await
        .expect("the app database connection");
    setup_connection
        .batch_execute("CREATE TABLE e2e_payouts (ref text NOT NULL)")
        .await
        .expect("create the e2e_payouts table");
    drop(setup_connection);

    let mut scenario = Scenario::start(WORKER, "txn03")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::RerunDesk, mode);
    let app = program::producer_with_app_database(mode, &url, &app_url).expect("the producer");

    // A short worker with no app database installs the horsies schema (and opens today's id range), so the
    // application can install the outbox table before its worker starts.
    let setup = scenario
        .workers
        .start(selection, "setup", &[(APP_DATABASE_URL_VARIABLE, "")])
        .expect("the setup worker starts");
    let _setup_id = live_worker_id(&app, scenario.workers.pid(setup)).await;
    let _setup_exit = scenario
        .workers
        .get(setup)
        .terminate()
        .expect("the stop of the setup worker");
    let installed = app.ops().install_outbox(program::PAYOUTS_DATABASE).await;
    assert!(
        matches!(installed, OutboxInstallOutcome::OutboxInstalled),
        "install_outbox: {installed:?}"
    );
    scenario_after_install(mode, &mut scenario, &app, &url, &app_url).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_03_a_keyed_task_rerun_goes_through_the_outbox_relay() {
    scenario(Mode::SharedAsync).await;
}
