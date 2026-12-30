//! Scenario TXN-02: the storefront on its own database, relayed by poll and by LISTEN.
//!
//! The application installs the outbox table of its app database with `ops().install_outbox` before its worker
//! starts, as the Python scenario does.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::time::{Duration, Instant};

use perennial::{
    Client, DurableRunRef, HealthCheckName, HealthCheckStatus, HeldAnswer, NoError, Once,
    OutboxInstallOutcome, PageRequest, Reason, ReasonCode, RelayWake, RunEndKind, RunFilter,
    SendHeld, SendOutcome, SignalOrStartHeld, SignalOrStartOutcome, StartHeld, StartOutcome,
    TaskRunRef, WorkerEntry,
};
use perennial_e2e::harness::{
    Scenario, WorkerExit, WorkerRef, WorkerStart, live_worker_id, wait_until, worker_start,
};
use perennial_e2e::helpers::{wait_effect_keys, wait_for_end};
use perennial_e2e::invariants::{self, BodyKey, EffectSet, body_key, completed_text, effect_set};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::programs::storefront::{
    self as program, APP_DATABASE_URL_VARIABLE, CartRef, Done, GoSignal, POLL_EVERY,
    SESSION_URL_VARIABLE, WAKE_VARIABLE,
};
use perennial_e2e::selection::{Mode, Program, Selection};
use perennial_e2e::wrk_txn_helpers::{answer_of, assert_call_not_yet_applied, wait_for_task_end};
use perennial_program_test_support::database::{ScratchDatabase, url_with_query_parameter};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");

const HOLD_OUTBOX_DELETE: &str = "
CREATE OR REPLACE FUNCTION e2e_hold_outbox_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(600);
    RETURN OLD;
END $$;
CREATE TRIGGER e2e_hold_outbox_delete BEFORE DELETE ON public.perennial_app_outbox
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
            "DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.perennial_app_outbox;\n\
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
        .query_one("SELECT count(*) FROM public.perennial_app_outbox", &[])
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
        let _rows = perennial::CallerConnection::execute(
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
            .after_commit()
            .start(program::checkout_call(reference.clone()))
            .await
            .expect("the held start checkout");
        let sent = tx
            .after_commit()
            .send(program::email_call(reference.clone()))
            .await
            .expect("the held send email");
        let session = tx
            .after_commit()
            .signal_or_start(
                program::cart_session_call(reference),
                Once::keep(
                    format!("cart-session-{cart_id}"),
                    Duration::from_secs(60 * 60),
                ),
                program::GO_SIGNAL.with_match_key(
                    GoSignal {
                        note: format!("note-{cart_id}"),
                    },
                    cart_id,
                ),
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
        Err(reason)
            if matches!(
                reason.code(),
                ReasonCode::RunNotFound | ReasonCode::RunNotFoundMayStillCommit
            ) =>
        {
            None
        }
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
    // guarantee: O17p
    assert_eq!(
        first_end,
        Done {
            effect: "checkout".to_owned(),
            cart_id: "c00".to_owned(),
        },
        "c00 checkout"
    );
    // The delete of the first row fails at the work deadline of the relay (one beat interval), and the relay then
    // applies the email row. The kill takes an email that runs, and an email has no retry. So its end comes first.
    // The held call reads `CallNotYetApplied` while its outbox row stays, so the run itself says that it was applied.
    wait_until(
        async || app.state(&first[0].sent.run).await.ok(),
        STEP_BOUND,
        "c00: the poll relay applied the email send",
    )
    .await;
    if let Err(failure) = wait_for_task_end(app, &first[0].sent.run, STEP_BOUND).await {
        panic!("c00 email did not complete before the kill: {failure}");
    }
    // guarantee: O18p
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
    // guarantee: O19p
    assert!(!alive, "the poll worker is dead");
    // guarantee: O21p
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
            |answer| matches!(answer, HeldAnswer::Resolved(StartOutcome::Started(_))),
            &what,
        )
        .await
        {
            HeldAnswer::Resolved(StartOutcome::Started(started)) => started,
            other => panic!("{what}: {other:?}"),
        };
        // guarantee: O16p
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
            |answer| matches!(answer, HeldAnswer::Resolved(StartOutcome::Started(_))),
            &what,
        )
        .await
        {
            HeldAnswer::Resolved(StartOutcome::Started(started)) => started,
            other => panic!("{what}: {other:?}"),
        };
        assert_eq!(
            started.run.id(),
            cart.started.run.id(),
            "{what}: {started:?}"
        );

        let what = format!("{cart_id}: email send applied");
        let sent = match answer_of(
            app,
            &cart.sent.call,
            |answer| matches!(answer, HeldAnswer::Resolved(SendOutcome::Sent(_))),
            &what,
        )
        .await
        {
            HeldAnswer::Resolved(SendOutcome::Sent(sent)) => sent,
            other => panic!("{what}: {other:?}"),
        };
        assert_eq!(sent.run.id(), cart.sent.run.id(), "{what}: {sent:?}");

        let what = format!("{cart_id}: cart session signal_or_start applied");
        let session = match answer_of(
            app,
            &cart.session.call,
            |answer| {
                matches!(
                    answer,
                    HeldAnswer::Resolved(SignalOrStartOutcome::StartedWithSignal(_))
                )
            },
            &what,
        )
        .await
        {
            HeldAnswer::Resolved(SignalOrStartOutcome::StartedWithSignal(session)) => session,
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
        invariants::check_signals_once(
            app,
            &session.run,
            &[(
                session.sent.delivery,
                invariants::SignalResolution::Consumed,
            )],
        )
        .await;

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

    // A short worker with no app database installs the Perennial schema (and opens today's id range), so the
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
    let installed = app.ops().install_outbox(program::SALES_DATABASE).await;
    assert!(
        matches!(installed, OutboxInstallOutcome::OutboxInstalled),
        "install_outbox: {installed:?}"
    );
    scenario_after_install(mode, &mut scenario, &app, &url, &app_url).await;
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_02_storefront_on_its_own_database() {
    scenario(Mode::SharedAsync).await;
}

// --- The relay wake of a worker

/// Engine tuning: the time between two reads of the answer of a held call. A longer pause makes the measured times longer
/// by as much; every time that the test compares holds for any pause.
const ANSWER_READ_PAUSE: Duration = Duration::from_millis(20);

/// The wait of a listening relay after a pass when no notice comes (`RELAY_LISTEN_SAFETY_PASS_EVERY` of
/// core/worker/src/worker/relay/wake.rs).
const SAFETY_PASS_EVERY: Duration = Duration::from_secs(5);

/// What one pass over one row and the reads around it may take on a loaded machine (the relay tests of the core use the
/// same margin). The longest time from the commit of a call until it was applied, measured with the Python client, three
/// test processes at once on 16 cores at a load of 40: 38 ms with a notice, 313 ms with a poll every 200 ms, 5,023 ms with
/// the safety pass alone. It stays well below `SAFETY_PASS_EVERY`: a call that is committed right after a pass and applied
/// within it did not wait for the safety pass.
const PASS_MARGIN: Duration = Duration::from_secs(1);

/// Engine tuning: the calls that the test measures for each relay wake. Each one alone decides.
const ROUNDS: usize = 3;

/// The application name of the sessions that the worker under test opens on the app database. Its relay holds one session
/// for its passes, and one more when it listens (core/worker/src/worker/connection_fit/app_database_relays.rs).
const WORKER_SESSIONS: &str = "e2e_relay_worker";

/// The scenario of a relay wake: the app database with its outbox, and the live workers.
struct RelayScenario {
    // The workers stop before the app database drops (field order): a dropped database ends their relay with an error.
    scenario: Scenario,
    app_url: String,
    _app_database: ScratchDatabase,
}

impl RelayScenario {
    /// A fresh app database with the table of the application and the outbox table. A short worker with no app database
    /// installs the Perennial schema first: the install of the outbox compares the two installations.
    async fn start(label: &str) -> RelayScenario {
        let app_database = ScratchDatabase::create("txn02relayapp")
            .await
            .expect("the app database");
        let app_url = app_database.url().to_owned();
        ledger::connect(&app_url)
            .await
            .expect("the app database connection")
            .batch_execute("CREATE TABLE e2e_carts (cart_id text PRIMARY KEY)")
            .await
            .expect("create the e2e_carts table");
        let scenario = Scenario::start(WORKER, label)
            .await
            .expect("the scenario starts");
        let mut relay = RelayScenario {
            scenario,
            app_url,
            _app_database: app_database,
        };
        let app = relay.application(poll());
        let setup = relay
            .scenario
            .workers
            .start(
                Selection::standard(Program::Storefront, Mode::SharedAsync),
                "setup",
                &[(APP_DATABASE_URL_VARIABLE, ""), (WAKE_VARIABLE, "poll")],
            )
            .expect("the setup worker starts");
        let _setup_id = live_worker_id(&app, relay.scenario.workers.pid(setup)).await;
        let _setup_exit = relay
            .scenario
            .workers
            .get(setup)
            .terminate()
            .expect("the stop of the setup worker");
        let installed = app.ops().install_outbox(program::SALES_DATABASE).await;
        assert!(
            matches!(installed, OutboxInstallOutcome::OutboxInstalled),
            "install_outbox: {installed:?}"
        );
        app.close().await;
        relay
    }

    /// An application of the storefront that declares the app database with `relay_wake`.
    fn application(&self, relay_wake: RelayWake) -> Client {
        program::producer_with_relay_wake(
            Mode::SharedAsync,
            &self.scenario.url,
            &self.app_url,
            relay_wake,
        )
        .expect("the storefront application")
    }

    /// Start a worker that relays the app database with the wake that `env` names. Its sessions on the app database have
    /// the application name `WORKER_SESSIONS`.
    fn start_worker(&mut self, name: &str, env: &[(&str, &str)]) -> WorkerRef {
        let app_url = url_with_query_parameter(&self.app_url, "application_name", WORKER_SESSIONS)
            .expect("the app database URL of the worker");
        let mut environment = vec![(APP_DATABASE_URL_VARIABLE, app_url.as_str())];
        environment.extend_from_slice(env);
        self.scenario
            .workers
            .start(
                Selection::standard(Program::Storefront, Mode::SharedAsync),
                name,
                &environment,
            )
            .expect("the worker starts")
    }

    /// The open sessions of the worker under test on the app database.
    async fn sessions_of_the_worker(&self) -> i64 {
        ledger::connect(&self.app_url)
            .await
            .expect("the app database connection")
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND application_name = $1",
                &[&WORKER_SESSIONS],
            )
            .await
            .expect("read the sessions of the app database")
            .get(0)
    }

    /// Every call of every cart had its effect once.
    async fn check_carts_done(&self, app: &Client, cart_ids: &[&str]) {
        let url = &self.scenario.url;
        wait_effect_keys(url, "checkout", cart_ids).await;
        wait_effect_keys(url, "email", cart_ids).await;
        let ended = async || {
            for open_runs in [
                RunFilter::from(
                    RunFilter::open_workflow_runs()
                        .states(&[perennial::OpenWorkflowRunState::Active]),
                ),
                RunFilter::open_task_runs()
                    .states(&[
                        perennial::TaskRunOpenCode::Claimed,
                        perennial::TaskRunOpenCode::Running,
                        perennial::TaskRunOpenCode::Cancelling,
                    ])
                    .into(),
            ] {
                let listed = app
                    .ops()
                    .list_runs(open_runs, PageRequest::first(1))
                    .await
                    .expect("list the open runs");
                if !listed.items.is_empty() {
                    return None;
                }
            }
            Some(())
        };
        // A body writes its effect before its run ends. A run that never ends fails here at the bound.
        wait_until(ended, STEP_BOUND, "the ends of the runs of the carts").await;
        invariants::check_effects_once(
            url,
            &effect_set(&[("checkout", cart_ids), ("email", cart_ids)]),
        )
        .await;
        invariants::check_no_stuck_run(app).await;
    }

    /// Stop the workers, then drop the app database.
    fn finish(self) {
        self.scenario.finish().expect("the scenario finishes clean");
    }
}

fn poll() -> RelayWake {
    RelayWake::Poll(POLL_EVERY)
}

/// When a relay applied the held start of a cart.
struct ApplyTimes {
    committed_at: Instant,
    /// The begin of the last read that did not find it applied, or the time before the commit when there is none. The
    /// pass that applied it ended later, so a relay that hears nothing passes again `SAFETY_PASS_EVERY` later at the
    /// earliest.
    not_applied_at: Instant,
    /// The end of the first read that found it applied.
    applied_by: Instant,
}

/// Commit one cart through `app` and read the answer of its held start until a relay applied it.
async fn apply_times(app: &Client, app_url: &str, cart_id: &str) -> ApplyTimes {
    let mut not_applied_at = Instant::now();
    let cart = commit_cart(app, app_url, cart_id).await;
    let committed_at = Instant::now();
    loop {
        let asked_at = Instant::now();
        let answer = app.held_answer(&cart.started.call).await;
        let read_at = Instant::now();
        match answer {
            Ok(HeldAnswer::Resolved(StartOutcome::Started(_))) => {
                return ApplyTimes {
                    committed_at,
                    not_applied_at,
                    applied_by: read_at,
                };
            }
            Ok(HeldAnswer::CallNotYetApplied) => {}
            other => panic!("{cart_id}: {other:?}"),
        }
        assert!(
            read_at - committed_at < STEP_BOUND,
            "{cart_id}: not applied within {STEP_BOUND:?}"
        );
        not_applied_at = asked_at;
        tokio::time::sleep(ANSWER_READ_PAUSE).await;
    }
}

/// The worker declares a relay that listens. A call whose commit sends the notice is applied at the notice; a call of an
/// application that declares a polling relay sends no notice, and waits for the safety pass of the worker: the worker
/// does not poll between the two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_02_a_listening_relay_applies_a_call_at_its_notice_and_one_without_a_notice_at_the_safety_pass()
 {
    let mut relay = RelayScenario::start("txn02_listen").await;
    let app_url = relay.app_url.clone();
    let worker = relay.start_worker("listen", &[(WAKE_VARIABLE, "listen")]);
    let app = relay.application(RelayWake::ListenOnDatabaseUrl);
    let app_without_notices = relay.application(poll());
    let _worker_id = live_worker_id(&app, relay.scenario.workers.pid(worker)).await;

    let mut last = apply_times(&app, &app_url, "first").await;
    // guarantee: O19p
    assert_eq!(
        relay.sessions_of_the_worker().await,
        2,
        "the relay of the worker holds no session for its LISTEN"
    );
    // Each later call is committed right after a pass: the next safety pass is not due yet.
    for number in 0..ROUNDS {
        let heard = apply_times(&app, &app_url, &format!("notice-{number}")).await;
        let waited = heard.applied_by - heard.committed_at;
        let since_pass = heard.applied_by - last.not_applied_at;
        // guarantee: O21p
        assert!(
            waited < PASS_MARGIN && since_pass < SAFETY_PASS_EVERY,
            "notice-{number}: applied {waited:?} after its commit, {since_pass:?} after the last pass: not at its notice"
        );
        last = heard;
    }

    let silent = apply_times(&app_without_notices, &app_url, "silent").await;
    let since_pass = silent.applied_by - last.not_applied_at;
    // guarantee: O19p
    assert!(
        since_pass >= SAFETY_PASS_EVERY,
        "applied {since_pass:?} after the last pass with no notice: the relay reads the outbox more often than its safety \
         pass"
    );
    let waited = silent.applied_by - silent.committed_at;
    // guarantee: O21p
    assert!(
        waited < SAFETY_PASS_EVERY + PASS_MARGIN,
        "applied {waited:?} after its commit, later than the safety pass"
    );
    relay
        .check_carts_done(
            &app,
            &["first", "notice-0", "notice-1", "notice-2", "silent"],
        )
        .await;
    app.close().await;
    app_without_notices.close().await;
    relay.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_02_a_polling_relay_applies_a_call_within_its_interval_and_holds_no_listen() {
    let mut relay = RelayScenario::start("txn02_poll").await;
    let app_url = relay.app_url.clone();
    let worker = relay.start_worker("poll", &[(WAKE_VARIABLE, "poll")]);
    let app = relay.application(poll());
    let _worker_id = live_worker_id(&app, relay.scenario.workers.pid(worker)).await;
    let _first = apply_times(&app, &app_url, "first").await;
    // guarantee: O19p
    assert_eq!(
        relay.sessions_of_the_worker().await,
        1,
        "a relay that polls holds a session for a LISTEN"
    );
    for number in 0..ROUNDS {
        let polled = apply_times(&app, &app_url, &format!("poll-{number}")).await;
        let waited = polled.applied_by - polled.committed_at;
        // guarantee: O21p
        assert!(
            waited < POLL_EVERY + PASS_MARGIN,
            "poll-{number}: applied {waited:?} after its commit, with a poll every {POLL_EVERY:?}"
        );
    }
    relay
        .check_carts_done(&app, &["first", "poll-0", "poll-1", "poll-2"])
        .await;
    app.close().await;
    relay.finish();
}

/// How a worker refuses its start when the LISTEN of its relay cannot work.
struct ListenRefusal {
    /// The exit code of `perennial worker` for the refusal: 3 a deployment problem.
    exit_code: i32,
    line: &'static str,
}

/// A LISTEN that can never work is a wrong configuration: the worker exits at its start, names the cause, and the
/// committed calls stay in the outbox. The same worker program with a session URL of the app database relays them.
async fn a_worker_that_cannot_listen_refuses(
    mut relay: RelayScenario,
    session_url: &str,
    refusal: &ListenRefusal,
) {
    let app_url = relay.app_url.clone();
    let app = relay.application(poll());
    let cart = commit_cart(&app, &app_url, "c1").await;
    let listen_on = |session_url: &str| {
        [
            (WAKE_VARIABLE, "listen_on_session_url".to_owned()),
            (SESSION_URL_VARIABLE, session_url.to_owned()),
        ]
    };
    let deaf_env = listen_on(session_url);
    let deaf = relay.start_worker("deaf", &deaf_env.each_ref().map(|(k, v)| (*k, v.as_str())));
    let worker = relay.scenario.workers.get(deaf);
    let started = worker_start(worker).await;
    // guarantee: O19p
    assert_eq!(
        started,
        WorkerStart::Exited(WorkerExit::Code(refusal.exit_code)),
        "the worker that cannot listen: {}",
        worker.log_tail()
    );
    let log = worker.log_tail();
    // guarantee: O19p
    assert!(
        log.lines().any(|line| line.starts_with(refusal.line)),
        "{log}"
    );
    assert_eq!(
        worker.leaked_children().expect("read the process table"),
        Vec::<u32>::new()
    );
    assert_call_not_yet_applied(&app, &cart.started.call, "the held start").await;
    assert_call_not_yet_applied(&app, &cart.sent.call, "the held send").await;
    assert_call_not_yet_applied(&app, &cart.session.call, "the held signal or start").await;
    assert_eq!(outbox_count(&app_url).await, 3);

    let hearing_env = listen_on(&app_url);
    let hearing = relay.start_worker(
        "hearing",
        &hearing_env.each_ref().map(|(k, v)| (*k, v.as_str())),
    );
    let _hearing_id = live_worker_id(&app, relay.scenario.workers.pid(hearing)).await;
    relay.check_carts_done(&app, &["c1"]).await;
    app.close().await;
    relay.finish();
}

/// The session URL names the Perennial database, which gets no notice of the app database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_02_a_worker_whose_relay_cannot_listen_refuses_its_start_and_relays_nothing_listen_on_another_database()
 {
    let relay = RelayScenario::start("txn02_deaf_other").await;
    let perennial_url = relay.scenario.url.clone();
    let refusal = ListenRefusal {
        exit_code: 3,
        line: "worker refused (APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED)",
    };
    a_worker_that_cannot_listen_refuses(relay, &perennial_url, &refusal).await;
}

/// Nothing answers on the URL of the LISTEN. The worker starts and serves, the relay applies each held call by its poll,
/// and the health report names the app database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_02_a_worker_whose_app_database_does_not_answer_its_listen_serves_and_relays_by_polling()
 {
    let mut relay = RelayScenario::start("txn02_polls_for_now").await;
    let app_url = relay.app_url.clone();
    let app = relay.application(poll());
    let worker = relay.start_worker(
        "polls_for_now",
        &[
            (WAKE_VARIABLE, "listen_on_session_url"),
            (
                SESSION_URL_VARIABLE,
                "postgresql://postgres@127.0.0.1:1/no_server",
            ),
        ],
    );
    let worker_id = live_worker_id(&app, relay.scenario.workers.pid(worker)).await;
    commit_cart(&app, &app_url, "c1").await;
    relay.check_carts_done(&app, &["c1"]).await;
    let deadline = Instant::now() + STEP_BOUND;
    let relays = loop {
        let health = app.ops().health().await.expect("the health report reads");
        let named = health.workers.iter().any(|entry| match entry {
            WorkerEntry::Reported(facts) => {
                facts.id == worker_id && facts.app_databases_without_listen.len() == 1
            }
            WorkerEntry::WithoutSnapshot { .. } => false,
        });
        if named {
            break health
                .checks
                .into_iter()
                .find(|check| check.name == HealthCheckName::AppDatabaseRelays)
                .expect("the report holds the check");
        }
        assert!(
            Instant::now() < deadline,
            "the snapshot of the worker names no app database without a LISTEN"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // guarantee: O19p
    assert_eq!(relays.status, HealthCheckStatus::Failing, "{relays:?}");
    app.close().await;
    relay.finish();
}
