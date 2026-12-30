//! Live PostgreSQL tests of the relay wake of a separate app database, each
//! through a worker's relays ([`crate::worker::worker::WorkerCoordinator::run_app_outbox_relays`]):
//! a call committed in an app database whose relay listens is relayed at its
//! notice (LISTEN on the database URL, and on a session URL); a call whose
//! notice is lost is relayed by the safety pass; a polling relay relays
//! within its interval; the outbox lives in the declared schema; a relay whose
//! app database does not answer starts without its LISTEN, relays by its safety
//! pass and listens once the database answers; a worker refuses to start when a
//! LISTEN does not receive the notices of the app database; and a listener that
//! stops while the relays run ends every relay with the database and the cause.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::app_databases::RelayWithoutListen;
use super::wake::APP_DATABASE_START_WAIT;
use super::worker_pass_tests::{
    commit_outbox_call, commit_outbox_call_into, orders, outbox_answer, outbox_ids, relay_world_on,
    relay_world_with, start_relays, task_send, wait_until_applied, with_running_relays, OutboxCall,
    RelayWorld, WorldWake, RELAY_WAIT_BOUND,
};
use super::{AppOutboxRelayRefusal, AppOutboxRelayRefused, RELAY_LISTEN_SAFETY_PASS_EVERY};
use perennial_core_db::db::ConnectPurpose;
use perennial_core_db::db_test_support::gated_server::GatedServer;
use perennial_core_db::db_test_support::silent_server::SilentServer;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseLocation, AppDatabases, OutboxSchema, RelayPollEvery, RelayWake, SeparateAppDatabase,
};
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::outbox::{AppOutbox, CallAnswerOutcome, OutboxNotice};
use perennial_core_store::broker::process_listener::ProcessListener;
use perennial_core_store::test_support::TestDatabase;

/// A URL with nothing listening on its port.
const UNREACHABLE_URL: &str = "postgresql://user@127.0.0.1:1/none";

/// The longest a test waits for one later LISTEN attempt: the longest wait of
/// the retries with its jitter, and time for the attempt.
const LISTEN_AGAIN_BOUND: Duration = Duration::from_secs(45);

/// Commits one send and waits until the relay applied it: the relay runs and
/// waits for its next wake after the pass that applied it.
async fn relay_one_send(world: &RelayWorld) {
    let send = task_send(&world.h, None);
    let call = commit_outbox_call(world, OutboxCall::Send(&send)).await;
    let _waited = wait_until_applied(world, &call, RELAY_WAIT_BOUND).await;
}

/// A send committed while the relay waits is applied well before the
/// safety pass: its notice woke the relay.
async fn assert_a_notice_wakes_the_relay(wake: WorldWake) {
    let world = relay_world_with(wake, OutboxSchema::public()).await;
    with_running_relays(&world, async {
        relay_one_send(&world).await;
        let send = task_send(&world.h, None);
        let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
        let waited = wait_until_applied(&world, &call, RELAY_WAIT_BOUND).await;
        assert!(
            waited < RELAY_LISTEN_SAFETY_PASS_EVERY / 2,
            "{wake:?}: relayed after {waited:?}, not at its notice"
        );
    })
    .await;
    assert!(outbox_ids(&world).await.is_empty());
    world.teardown().await;
}

#[tokio::test]
async fn a_held_send_in_an_app_database_whose_relay_listens_on_its_database_url_is_relayed_at_its_notice(
) {
    assert_a_notice_wakes_the_relay(WorldWake::ListenOnDatabaseUrl).await;
}

#[tokio::test]
async fn a_held_send_in_an_app_database_whose_relay_listens_on_a_session_url_is_relayed_at_its_notice(
) {
    assert_a_notice_wakes_the_relay(WorldWake::ListenOnSessionUrlOfTheSameDatabase).await;
}

/// A row written with no notice (as when a notice is lost) waits for the
/// safety pass: not applied a second after its commit, applied by the
/// safety pass that follows the last pass.
#[tokio::test]
async fn a_call_whose_notice_is_lost_is_relayed_by_the_safety_pass() {
    let world = relay_world_with(WorldWake::ListenOnDatabaseUrl, OutboxSchema::public()).await;
    let silent = AppOutbox::new(orders(), OutboxSchema::public(), OutboxNotice::NoNotice);
    with_running_relays(&world, async {
        relay_one_send(&world).await;
        let after_last_pass = Instant::now();
        let send = task_send(&world.h, None);
        let call = commit_outbox_call_into(&world, &silent, OutboxCall::Send(&send)).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            outbox_answer(&world, &call).await,
            CallAnswerOutcome::NotYetApplied,
            "no notice was sent, and the safety pass is not due"
        );
        let _waited = wait_until_applied(&world, &call, RELAY_WAIT_BOUND).await;
        let since_last_pass = after_last_pass.elapsed();
        assert!(
            since_last_pass >= RELAY_LISTEN_SAFETY_PASS_EVERY - Duration::from_millis(500),
            "applied after {since_last_pass:?}, before the safety pass was due"
        );
    })
    .await;
    world.teardown().await;
}

/// Closes the process listener that the relay of the world's app database
/// holds (the key of its database URL, with the worker's socket settings),
/// as its owner does.
async fn close_the_relay_listener(world: &RelayWorld) {
    let socket = PostgresConfig::from_database_url(world.h.db.url()).socket_settings();
    let same_key =
        ProcessListener::on_session_url(world.app_db.url(), socket, ConnectPurpose::Writes);
    same_key.close_shared_for_test().await;
}

/// The relay runs and waits on its LISTEN; then its listener is closed. The
/// relays end at once with `AppOutboxListenStopped`, which names the app
/// database and the listen URL and says why no notice comes again.
#[tokio::test]
async fn a_listener_that_stops_while_the_relays_run_ends_every_relay_with_its_database_and_cause() {
    let world = relay_world_with(WorldWake::ListenOnDatabaseUrl, OutboxSchema::public()).await;
    let stop = CancellationToken::new();
    let relays = world.worker.run_app_outbox_relays(&stop);
    let close = async {
        relay_one_send(&world).await;
        close_the_relay_listener(&world).await;
    };
    let both = async { tokio::join!(relays, close) };
    let (ended, ()) = tokio::time::timeout(RELAY_WAIT_BOUND, both)
        .await
        .expect("the relays end within the bound");
    let stopped = ended.expect_err("a stopped listener ends the relays");
    assert_eq!(stopped.database, orders());
    let reported = stopped.to_string();
    for part in [
        "app database orders",
        stopped.listen_url.as_str(),
        "its listener was closed",
        "every relay of the worker ended",
    ] {
        assert!(reported.contains(part), "{part:?} is not in: {reported}");
    }
    assert!(!stop.is_cancelled(), "the relays ended without a stop");
    world.teardown().await;
}

#[tokio::test]
async fn a_worker_that_polls_relays_a_committed_call_within_its_interval() {
    let every = Duration::from_millis(300);
    let world = relay_world_with(WorldWake::Poll(every), OutboxSchema::public()).await;
    assert_eq!(world.outbox.notice(), OutboxNotice::NoNotice);
    with_running_relays(&world, async {
        relay_one_send(&world).await;
        let send = task_send(&world.h, None);
        let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
        let waited = wait_until_applied(&world, &call, RELAY_WAIT_BOUND).await;
        assert!(
            waited < every + Duration::from_secs(1),
            "relayed after {waited:?} with a poll every {every:?}"
        );
    })
    .await;
    world.teardown().await;
}

/// The outbox table is created in the declared schema (a name that needs
/// quoting) and nowhere else; a call is written there, probed there, and
/// relayed from there.
#[tokio::test]
async fn the_outbox_of_an_app_database_lives_in_its_declared_schema() {
    let schema = OutboxSchema::parse("Relay \"Box\" $1").expect("schema");
    let wake = WorldWake::Poll(Duration::from_millis(100));
    let world = relay_world_with(wake, schema.clone()).await;
    let client = world.app_db.client();
    let placed: Vec<String> = client
        .query(
            "SELECT schemaname::text FROM pg_tables WHERE tablename = 'perennial_app_outbox'",
            &[],
        )
        .await
        .expect("tables")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(placed, [schema.as_str()]);
    let send = task_send(&world.h, None);
    let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
    assert_eq!(outbox_ids(&world).await, [send.task_run_id]);
    assert_eq!(
        outbox_answer(&world, &call).await,
        CallAnswerOutcome::NotYetApplied
    );
    with_running_relays(&world, async {
        let _waited = wait_until_applied(&world, &call, RELAY_WAIT_BOUND).await;
    })
    .await;
    assert!(outbox_ids(&world).await.is_empty());
    world.teardown().await;
}

/// The app databases with one separate entry `orders` at `url` woken by
/// `wake`.
fn orders_at(url: &str, wake: RelayWake) -> AppDatabases {
    AppDatabases::new([(
        "orders",
        AppDatabaseLocation::Separate(SeparateAppDatabase::new(url, OutboxSchema::public(), wake)),
    )])
    .expect("app databases")
}

/// A LISTEN URL whose LISTEN does not receive the NOTIFY sent through the
/// database URL (here another database, as a transaction pooler that drops
/// the LISTEN does) refuses the start, naming the app database; it is not
/// retryable.
#[tokio::test]
async fn a_worker_refuses_to_start_when_its_listen_url_does_not_receive_the_notices_of_the_app_database(
) {
    let app_db = TestDatabase::create_empty().await;
    let other = TestDatabase::create_empty().await;
    let declared = orders_at(
        app_db.url(),
        RelayWake::ListenOnSessionUrl {
            session_url: other.url().to_owned(),
        },
    );
    let refused = start_relays(&declared, app_db.url()).await.err();
    match &refused {
        Some(AppOutboxRelayRefused {
            database,
            cause: AppOutboxRelayRefusal::ListenNotDelivered { .. },
        }) if *database == orders() => {}
        other => panic!("a refusal for a LISTEN that receives nothing expected: {other:?}"),
    }
    let text = refused
        .map(|refusal| refusal.to_string())
        .unwrap_or_default();
    assert!(
        text.contains("app database orders") && text.contains("transaction pooler"),
        "{text}"
    );
    app_db.drop().await;
    other.drop().await;
}

/// An app database that nothing answers for, on the database URL or on a
/// session URL: the relays start, and that relay is without its LISTEN. A relay
/// that polls lacks no LISTEN.
#[tokio::test]
async fn an_app_database_that_cannot_be_reached_starts_its_relay_without_its_listen() {
    let app_db = TestDatabase::create_empty().await;
    let every = RelayPollEvery::parse(Duration::from_secs(1)).expect("interval");
    for (declared, expected) in [
        (
            orders_at(UNREACHABLE_URL, RelayWake::ListenOnDatabaseUrl),
            vec!["orders"],
        ),
        (
            orders_at(
                app_db.url(),
                RelayWake::ListenOnSessionUrl {
                    session_url: UNREACHABLE_URL.to_owned(),
                },
            ),
            vec!["orders"],
        ),
        (
            orders_at(UNREACHABLE_URL, RelayWake::Poll { every }),
            vec![],
        ),
    ] {
        let relays = start_relays(&declared, app_db.url())
            .await
            .expect("an app database that does not answer stops no start");
        assert_eq!(names_of(relays.without_listen()), expected);
        relays.close();
    }
    app_db.drop().await;
}

/// An app database that does not exist answers with an error that no later
/// attempt clears: the relay that listens refuses the start and names it.
#[tokio::test]
async fn an_app_database_that_does_not_exist_refuses_the_start_of_a_relay_that_listens() {
    let app_db = TestDatabase::create_empty().await;
    let missing = perennial_core_store::test_support::with_database(
        app_db.url(),
        "perennial_no_such_app_database",
    );
    let refused = start_relays(
        &orders_at(&missing, RelayWake::ListenOnDatabaseUrl),
        app_db.url(),
    )
    .await
    .err();
    assert!(
        matches!(
            &refused,
            Some(AppOutboxRelayRefused {
                database,
                cause: AppOutboxRelayRefusal::ListenNotSetUp(_),
            }) if *database == orders()
        ),
        "{refused:?}"
    );
    app_db.drop().await;
}

/// Two app databases accept a connection and never answer, and a third one
/// answers. The start waits for one bound, not for one per database, and the
/// third relay listens.
#[tokio::test]
async fn app_databases_that_never_answer_hold_the_start_for_one_bound_and_no_other_relay() {
    let answering = TestDatabase::create_empty().await;
    let (first, second) = (SilentServer::start().await, SilentServer::start().await);
    let listening = |url: &str| {
        AppDatabaseLocation::Separate(SeparateAppDatabase::new(
            url,
            OutboxSchema::public(),
            RelayWake::ListenOnDatabaseUrl,
        ))
    };
    let declared = AppDatabases::new([
        ("billing", listening(&first.url())),
        ("orders", listening(answering.url())),
        ("stock", listening(&second.url())),
    ])
    .expect("app databases");
    let started = Instant::now();
    let relays = start_relays(&declared, answering.url())
        .await
        .expect("a silent app database stops no start");
    let waited = started.elapsed();
    assert_eq!(names_of(relays.without_listen()), ["billing", "stock"]);
    assert!(
        waited >= APP_DATABASE_START_WAIT && waited < APP_DATABASE_START_WAIT * 2,
        "the start waited {waited:?}; one bound is {APP_DATABASE_START_WAIT:?}"
    );
    relays.close();
    drop(relays);
    answering.drop().await;
}

/// The LISTEN URL of the relay cannot be reached at the start. The relay applies
/// a call by its safety pass. Then the URL answers: the relay listens without a
/// restart of the worker, and a later call is applied at its notice.
#[tokio::test]
async fn a_relay_without_its_listen_polls_and_listens_once_its_app_database_answers() {
    let app_db = TestDatabase::create_empty().await;
    let gate = GatedServer::closed(app_db.url()).await;
    let wake = RelayWake::ListenOnSessionUrl {
        session_url: gate.url_for(app_db.url()),
    };
    let world = relay_world_on(app_db, wake, OutboxSchema::public()).await;
    assert_eq!(without_listen(&world), ["orders"]);
    assert!(gate.refused() >= 1, "the start tried the LISTEN");
    with_running_relays(&world, async {
        relay_one_send(&world).await;
        assert_eq!(
            without_listen(&world),
            ["orders"],
            "the call was applied with no LISTEN"
        );
        let refused_before = gate.refused();
        until("the relay tries its LISTEN again", || {
            gate.refused() > refused_before
        })
        .await;
        gate.open();
        until("the relay listens", || without_listen(&world).is_empty()).await;
        // The switch wakes the relay for one pass; the send after it is the one
        // that only a notice applies in time.
        relay_one_send(&world).await;
        let send = task_send(&world.h, None);
        let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
        let waited = wait_until_applied(&world, &call, RELAY_WAIT_BOUND).await;
        assert!(
            waited < RELAY_LISTEN_SAFETY_PASS_EVERY / 2,
            "relayed after {waited:?}, not at its notice"
        );
    })
    .await;
    assert!(outbox_ids(&world).await.is_empty());
    world.teardown().await;
}

/// The connection of the LISTEN ends while the relay runs, and the server takes
/// no new one. The worker names the database and the time of the loss, and the
/// relay applies a call by its safety pass. Once the server answers again, the
/// listener connects by itself and the worker names nothing any more.
#[tokio::test]
async fn a_relay_that_loses_its_listen_is_named_until_it_listens_again() {
    let app_db = TestDatabase::create_empty().await;
    let gate = GatedServer::closed(app_db.url()).await;
    gate.open();
    let wake = RelayWake::ListenOnSessionUrl {
        session_url: gate.url_for(app_db.url()),
    };
    let world = relay_world_on(app_db, wake, OutboxSchema::public()).await;
    assert!(without_listen(&world).is_empty(), "the LISTEN was set up");
    with_running_relays(&world, async {
        let before_the_loss = chrono::Utc::now();
        gate.close();
        until("the relay has lost its LISTEN", || {
            without_listen(&world) == ["orders"]
        })
        .await;
        let lost = world.worker.app_databases_without_listen();
        assert!(
            lost[0].since >= before_the_loss && lost[0].since <= chrono::Utc::now(),
            "{lost:?}, lost after {before_the_loss}"
        );
        relay_one_send(&world).await;
        let later = world.worker.app_databases_without_listen();
        assert_eq!(later.len(), 1, "the call was applied with no LISTEN");
        let moved = (later[0].since - lost[0].since).num_milliseconds().abs();
        assert!(moved < 100, "the time of the loss moved by {moved} ms");
        gate.open();
        until("the relay listens again", || {
            without_listen(&world).is_empty()
        })
        .await;
    })
    .await;
    assert!(outbox_ids(&world).await.is_empty());
    world.teardown().await;
}

/// The names of `databases`, in their order.
fn names_of(databases: Vec<RelayWithoutListen>) -> Vec<String> {
    databases
        .into_iter()
        .map(|relay| relay.database.as_str().to_owned())
        .collect()
}

/// The names of the app databases without a LISTEN that the worker reports.
fn without_listen(world: &RelayWorld) -> Vec<String> {
    let databases = world.worker.app_databases_without_listen();
    databases
        .into_iter()
        .map(|database| database.name)
        .collect()
}

/// Waits until `holds`, at most [`LISTEN_AGAIN_BOUND`].
///
/// Panics when the bound passes first.
async fn until(what: &str, holds: impl Fn() -> bool) {
    let started = Instant::now();
    while !holds() {
        assert!(
            started.elapsed() < LISTEN_AGAIN_BOUND,
            "{what}: not within {LISTEN_AGAIN_BOUND:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The variable of the transaction pooler URL of the PgBouncer fixture
/// (`clients/python/tests/fixtures/pgbouncer/`).
const TRANSACTION_POOLER_URL_VARIABLE: &str = "PERENNIAL_TEST_DATABASE_URL_TRANSACTION";

/// The URL of the database `database` through the transaction pooler of the
/// fixture. Panics when the variable is unset: the test never falls back to
/// another URL.
fn through_transaction_pooler(database: &str) -> String {
    let pooler = std::env::var(TRANSACTION_POOLER_URL_VARIABLE)
        .ok()
        .filter(|url| !url.trim().is_empty())
        .unwrap_or_else(|| {
            panic!("{TRANSACTION_POOLER_URL_VARIABLE} is not set to the transaction pooler URL")
        });
    perennial_core_store::test_support::with_database(
        &pooler.replacen("postgresql+psycopg://", "postgresql://", 1),
        database,
    )
}

/// A relay that listens on a database URL that goes through a transaction
/// pooler refuses the start: the LISTEN is accepted and the NOTIFY never
/// reaches it. The same database URL with a LISTEN on a direct session URL
/// starts.
#[tokio::test]
#[cfg_attr(
    not(feature = "pgbouncer-fixture-tests"),
    ignore = "needs the PgBouncer fixture of clients/python/tests/fixtures/pgbouncer and the feature pgbouncer-fixture-tests"
)]
async fn a_worker_refuses_to_start_when_its_relay_listens_on_a_database_url_through_a_transaction_pooler(
) {
    let app_db = TestDatabase::create_empty().await;
    let pooled = through_transaction_pooler(app_db.name());
    let refused = start_relays(
        &orders_at(&pooled, RelayWake::ListenOnDatabaseUrl),
        app_db.url(),
    )
    .await
    .err();
    assert!(
        matches!(
            &refused,
            Some(AppOutboxRelayRefused {
                cause: AppOutboxRelayRefusal::ListenNotDelivered { .. },
                ..
            })
        ),
        "{refused:?}"
    );
    let direct_session = RelayWake::ListenOnSessionUrl {
        session_url: app_db.url().to_owned(),
    };
    let started = start_relays(&orders_at(&pooled, direct_session), app_db.url())
        .await
        .expect("a LISTEN on the direct session URL receives the NOTIFY sent through the pooler");
    started.close();
    drop(started);
    app_db.drop().await;
}
