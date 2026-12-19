//! Scenario TXN-02: the storefront on its own database, relayed by poll and by LISTEN.
//!
//! BLOCKED: the Rust client at base 48c85a9f6 has no `Ops::install_outbox` and no `OutboxInstalled` type. The
//! scenario is complete up to that call; everything after it uses existing client APIs and compiles, but the test is
//! `#[ignore]` and panics at the missing call so an un-ignored run cannot pass silently. When the client adds the
//! outbox install call, replace the `panic!` with the call and un-ignore the test.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    CallAnswer, Client, DurableRunRef, NoError, Once, Reason, ReasonCode, RunEndKind, SendHeld,
    SendOutcome, SignalOrStartHeld, SignalOrStartOutcome, StartHeld, StartOutcome, TaskRunRef,
};
use horsies_e2e::harness::{Scenario, live_worker_id, wait_until};
use horsies_e2e::helpers::wait_for_end;
use horsies_e2e::invariants::{self, BodyKey, EffectSet, body_key, completed_text};
use horsies_e2e::ledger;
use horsies_e2e::liveness::STEP_BOUND;
use horsies_e2e::programs::storefront::{
    self as program, APP_DATABASE_URL_VARIABLE, CartRef, Done, GoSignal, WAKE_VARIABLE,
};
use horsies_e2e::selection::{Mode, Program, Selection};
use horsies_e2e::wrk_txn_helpers::{answer_of, assert_call_not_yet_applied, wait_for_task_end};
use horsies_program_test_support::database::ScratchDatabase;

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

const HOLD_OUTBOX_DELETE: &str = "
CREATE OR REPLACE FUNCTION e2e_hold_outbox_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(30);
    RETURN OLD;
END $$;
CREATE TRIGGER e2e_hold_outbox_delete BEFORE DELETE ON public.horsies_app_outbox
FOR EACH ROW EXECUTE FUNCTION e2e_hold_outbox_delete();
";

/// The held calls of one cart transaction on the app database outbox.
struct CartCalls {
    cart_id: String,
    started: StartHeld<DurableRunRef<CartRef, Done, NoError>>,
    sent: SendHeld<TaskRunRef<CartRef, Done, NoError>>,
    session: SignalOrStartHeld<DurableRunRef<CartRef, String, NoError>, Infallible>,
}

async fn hold_outbox_deletes(app_url: &str) {
    let connection = ledger::connect(app_url)
        .await
        .expect("the app database connection");
    connection
        .batch_execute(HOLD_OUTBOX_DELETE)
        .await
        .expect("install the outbox delete trigger");
}

async fn release_outbox_deletes(app_url: &str) {
    let connection = ledger::connect(app_url)
        .await
        .expect("the app database connection");
    let _rows = connection
        .query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid()",
            &[],
        )
        .await
        .expect("terminate the app database backends");
    connection
        .batch_execute(
            "DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.horsies_app_outbox;\n\
             DROP FUNCTION IF EXISTS e2e_hold_outbox_delete();",
        )
        .await
        .expect("remove the outbox delete trigger");
}

async fn outbox_count(app_url: &str) -> i64 {
    let connection = ledger::connect(app_url)
        .await
        .expect("the app database connection");
    let row = connection
        .query_one("SELECT count(*) FROM public.horsies_app_outbox", &[])
        .await
        .expect("read the outbox count");
    row.get(0)
}

async fn cart_rows(app_url: &str) -> i64 {
    let connection = ledger::connect(app_url)
        .await
        .expect("the app database connection");
    let row = connection
        .query_one("SELECT count(*) FROM e2e_carts", &[])
        .await
        .expect("read the cart row count");
    row.get(0)
}

/// One application transaction on the app database: the cart row, a held start of checkout, a held email send and a
/// held signal_or_start of cart_session; then the commit of the application.
async fn commit_cart(app: &Client, app_url: &str, cart_id: &str) -> CartCalls {
    let (mut pg_client, connection) = tokio_postgres::connect(app_url, tokio_postgres::NoTls)
        .await
        .expect("connect to the app database");
    let connection_task = tokio::spawn(async move {
        let _ended = connection.await;
    });
    let mut pg_tx = pg_client
        .transaction()
        .await
        .expect("begin the cart transaction");
    let (started, sent, session) = {
        let mut tx = app.transaction_in(&mut pg_tx, program::SALES_DATABASE);
        let _rows = horsies::CallerConnection::execute(
            tx.connection(),
            "INSERT INTO e2e_carts (cart_id) VALUES ($1)",
            &[cart_id],
        )
        .await
        .expect("insert the cart row");
        let reference = CartRef {
            cart_id: cart_id.to_owned(),
        };
        let started = tx
            .start(program::checkout_call(reference.clone()))
            .await
            .expect("the held start checkout");
        let sent = tx
            .send(program::email_call(reference.clone()))
            .await
            .expect("the held send email");
        let session = tx
            .signal_or_start(
                program::cart_session_call(reference),
                Once::keep(
                    format!("cart-session-{cart_id}"),
                    Duration::from_secs(60 * 60),
                ),
                program::GO_SIGNAL
                    .with(GoSignal {
                        note: format!("note-{cart_id}"),
                    })
                    .match_key(cart_id),
            )
            .await
            .expect("the held signal_or_start cart_session");
        (started, sent, session)
    };
    pg_tx.commit().await.expect("commit the cart transaction");
    drop(pg_client);
    connection_task.abort();
    CartCalls {
        cart_id: cart_id.to_owned(),
        started,
        sent,
        session,
    }
}

async fn scenario_after_install(
    mode: Mode,
    scenario: &mut Scenario,
    app: &Client,
    url: &str,
    app_url: &str,
) {
    let selection = Selection::standard(Program::Storefront, mode);

    // Phase 1: the poll relay applies a durable checkout start, then blocks before its row delete.
    hold_outbox_deletes(app_url).await;
    let poll = scenario
        .workers
        .start(
            selection,
            "poll",
            &[
                (APP_DATABASE_URL_VARIABLE, app_url),
                (WAKE_VARIABLE, "poll"),
            ],
        )
        .expect("the poll worker starts");
    let _poll_id = live_worker_id(app, scenario.workers.pid(poll)).await;
    let mut first = Vec::new();
    for n in 0..10 {
        let cart_id = format!("c{n:02}");
        first.push(commit_cart(app, app_url, &cart_id).await);
    }

    // The poll relay applied c00 and its checkout ran; the delete of the applied outbox row is held, so the outbox
    // row stays until the kill.
    let c00_found = async || match app.state(&first[0].started.run).await {
        Ok(_state) => Some(()),
        Err(reason) if reason.code() == ReasonCode::RunNotFound => None,
        Err(reason) => panic!("c00 state: {reason}"),
    };
    wait_until(
        c00_found,
        STEP_BOUND,
        "c00: the poll relay created its checkout run",
    )
    .await;
    let first_end = match wait_for_end(app, &first[0].started.run, STEP_BOUND).await {
        Ok(end) => end,
        Err(failure) => panic!("c00 checkout did not complete: {failure}"),
    };
    assert_eq!(
        first_end,
        Done {
            effect: "checkout".to_owned(),
            cart_id: "c00".to_owned(),
        },
        "c00 checkout"
    );
    assert_eq!(
        outbox_count(app_url).await,
        30,
        "the applied rows were not deleted: the trigger holds the delete"
    );
    for held in &first[1..] {
        assert_call_not_yet_applied(app, &held.started.call, &held.cart_id).await;
    }

    // The kill lands after the apply commit and before the delete: the outbox rows stay.
    let _exit = scenario
        .workers
        .get(poll)
        .kill_tree()
        .expect("the kill of the poll worker");
    let alive = scenario
        .workers
        .get(poll)
        .alive()
        .expect("poll the poll worker");
    assert!(!alive, "the poll worker is dead");
    assert_eq!(
        outbox_count(app_url).await,
        30,
        "the killed worker deleted no outbox row"
    );
    release_outbox_deletes(app_url).await;

    // Phase 2: the fresh LISTEN relay cleans the applied row without a second run and delivers the rest.
    let listen = scenario
        .workers
        .start(
            selection,
            "listen",
            &[
                (APP_DATABASE_URL_VARIABLE, app_url),
                (WAKE_VARIABLE, "listen"),
            ],
        )
        .expect("the listen worker starts");
    let _listen_id = live_worker_id(app, scenario.workers.pid(listen)).await;
    let first_batch_empty = async || (outbox_count(app_url).await == 0).then_some(());
    wait_until(
        first_batch_empty,
        STEP_BOUND,
        "the first batch outbox empty",
    )
    .await;
    for held in &first[1..] {
        let what = format!("{}: the fresh relay applied it", held.cart_id);
        let started = match answer_of(
            app,
            &held.started.call,
            |answer| matches!(answer, CallAnswer::Resolved(StartOutcome::Started(_))),
            &what,
        )
        .await
        {
            CallAnswer::Resolved(StartOutcome::Started(started)) => started,
            other => panic!("{what}: {other:?}"),
        };
        assert!(!started.already_started, "{what}: {started:?}");
        assert_eq!(
            started.run.id(),
            held.started.run.id(),
            "{what}: {started:?}"
        );
    }

    let mut second = Vec::new();
    for n in 10..20 {
        let cart_id = format!("c{n:02}");
        second.push(commit_cart(app, app_url, &cart_id).await);
    }
    let second_batch_empty = async || (outbox_count(app_url).await == 0).then_some(());
    wait_until(
        second_batch_empty,
        STEP_BOUND,
        "the second batch outbox empty",
    )
    .await;

    let mut carts = first;
    carts.extend(second);
    for cart in &carts {
        let cart_id = &cart.cart_id;
        let what = format!("{cart_id}: checkout start applied");
        let started = match answer_of(
            app,
            &cart.started.call,
            |answer| matches!(answer, CallAnswer::Resolved(StartOutcome::Started(_))),
            &what,
        )
        .await
        {
            CallAnswer::Resolved(StartOutcome::Started(started)) => started,
            other => panic!("{what}: {other:?}"),
        };
        assert!(!started.already_started, "{what}: {started:?}");
        assert_eq!(
            started.run.id(),
            cart.started.run.id(),
            "{what}: {started:?}"
        );

        let what = format!("{cart_id}: email send applied");
        let sent = match answer_of(
            app,
            &cart.sent.call,
            |answer| matches!(answer, CallAnswer::Resolved(SendOutcome::Sent(_))),
            &what,
        )
        .await
        {
            CallAnswer::Resolved(SendOutcome::Sent(sent)) => sent,
            other => panic!("{what}: {other:?}"),
        };
        assert!(!sent.already_sent, "{what}: {sent:?}");
        assert_eq!(sent.run.id(), cart.sent.run.id(), "{what}: {sent:?}");

        let what = format!("{cart_id}: cart session signal_or_start applied");
        let session = match answer_of(
            app,
            &cart.session.call,
            |answer| {
                matches!(
                    answer,
                    CallAnswer::Resolved(SignalOrStartOutcome::StartedWithSignal(_))
                )
            },
            &what,
        )
        .await
        {
            CallAnswer::Resolved(SignalOrStartOutcome::StartedWithSignal(session)) => session,
            other => panic!("{what}: {other:?}"),
        };
        assert_eq!(
            session.run.id(),
            cart.session.run.id(),
            "{what}: {session:?}"
        );

        let checkout_end = match wait_for_end(app, &started.run, STEP_BOUND).await {
            Ok(end) => end,
            Err(failure) => panic!("{cart_id} checkout did not complete: {failure}"),
        };
        let expected_checkout = Done {
            effect: "checkout".to_owned(),
            cart_id: cart_id.clone(),
        };
        assert_eq!(checkout_end, expected_checkout, "{cart_id} checkout");
        invariants::check_workflow_end(
            app,
            &started.run,
            RunEndKind::Completed,
            &completed_text(&expected_checkout),
        )
        .await;

        let session_end = match wait_for_end(app, &session.run, STEP_BOUND).await {
            Ok(end) => end,
            Err(failure) => panic!("{cart_id} cart_session did not complete: {failure}"),
        };
        let expected_note = format!("note-{cart_id}");
        assert_eq!(session_end, expected_note, "{cart_id} cart_session");
        invariants::check_workflow_end(
            app,
            &session.run,
            RunEndKind::Completed,
            &completed_text(&expected_note),
        )
        .await;
        invariants::check_signals_once(app, &session.run, &[session.sent.delivery]).await;

        let email_end = match wait_for_task_end(app, &sent.run, STEP_BOUND).await {
            Ok(end) => end,
            Err(failure) => panic!("{cart_id} email did not complete: {failure}"),
        };
        let expected_email = Done {
            effect: "email".to_owned(),
            cart_id: cart_id.clone(),
        };
        assert_eq!(email_end, expected_email, "{cart_id} email");
    }

    assert_eq!(cart_rows(app_url).await, 20, "cart rows");
    let ids: BTreeSet<String> = (0..20).map(|n| format!("c{n:02}")).collect();
    let mut effects = EffectSet::new();
    let _ = effects.insert("checkout".to_owned(), ids.clone());
    let _ = effects.insert("email".to_owned(), ids.clone());
    invariants::check_effects_once(url, &effects).await;
    let mut expected_starts: BTreeMap<BodyKey, usize> = BTreeMap::new();
    for cart_id in &ids {
        let _ = expected_starts.insert(body_key("checkout_step", cart_id.as_str()), 1);
        let _ = expected_starts.insert(body_key("email", cart_id.as_str()), 1);
    }
    invariants::check_body_starts(url, &expected_starts).await;
    let repeats = ledger::repeats(url).await.expect("read the repeats");
    assert!(repeats.is_empty(), "repeats: {repeats:?}");
    invariants::check_no_stuck_run(app).await;

    let alive = scenario
        .workers
        .get(listen)
        .alive()
        .expect("poll the listen worker");
    if alive {
        let _exit = scenario
            .workers
            .get(listen)
            .terminate()
            .expect("the stop of the listen worker");
    }
    release_outbox_deletes(app_url).await;
}

#[allow(unreachable_code)]
async fn scenario(mode: Mode) {
    let app_database = ScratchDatabase::create("txn02app")
        .await
        .expect("the app database");
    let app_url = app_database.url().to_owned();
    let setup_connection = ledger::connect(&app_url)
        .await
        .expect("the app database connection");
    setup_connection
        .batch_execute("CREATE TABLE e2e_carts (cart_id text PRIMARY KEY)")
        .await
        .expect("create the e2e_carts table");
    drop(setup_connection);

    let mut scenario = Scenario::start(WORKER, "txn02")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let selection = Selection::standard(Program::Storefront, mode);
    let app = program::producer_with_app_database(mode, &url, &app_url).expect("the producer");

    // A short worker with no app database installs the horsies schema (and opens today's id range), so the
    // application can install the outbox table before its worker starts.
    let setup = scenario
        .workers
        .start(
            selection,
            "setup",
            &[(APP_DATABASE_URL_VARIABLE, ""), (WAKE_VARIABLE, "poll")],
        )
        .expect("the setup worker starts");
    let _setup_id = live_worker_id(&app, scenario.workers.pid(setup)).await;
    let _setup_exit = scenario
        .workers
        .get(setup)
        .terminate()
        .expect("the stop of the setup worker");
    // BLOCKED: Python calls `installed = await app.ops().install_outbox(storefront.SALES_DATABASE)` and asserts
    // `isinstance(installed, horsies.OutboxInstalled)`. The Rust client at base 48c85a9f6 has no
    // `Ops::install_outbox` and no `OutboxInstalled` type.
    panic!("txn_02_storefront is blocked: the Rust client has no ops().install_outbox");
    scenario_after_install(mode, &mut scenario, &app, &url, &app_url).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "blocked: the Rust client at base 48c85a9f6 has no ops().install_outbox"]
async fn txn_02_storefront_on_its_own_database() {
    scenario(Mode::SharedAsync).await;
}
