//! How often the create of a test runtime and the boot of a worker go to the
//! server: exact counts of the exchanges and of the transactions, read on the
//! wire. A count that rises is a cost of every test and of every deploy.

use super::engine::{registration_of, BootInputs};
use super::tests::definitions;
use super::*;
use perennial_core_db::db::{ReadOnlyProof, PING_SQL};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::registries::{register_worker, RegistrationRequest};
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::history::maintenance::coverage::ensure_partition_coverage_at_boot;
use perennial_core_store::test_support::wire_recorder::{WireMessage, WireRecorder};
use perennial_core_store::test_support::{connect, proxied_url, server_address, TestDatabase};

/// What a piece of work sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Sent {
    /// The answers `ReadyForQuery`: one for each statement, script, or prepare of
    /// a statement that the client waited for. No [`PING_SQL`] counts: the pool
    /// sends one on a connection that was idle for more than 1 s, which depends on
    /// the speed of the host. The probes of a new connection have the same text.
    /// No [`ReadOnlyProof`] counts: its two texts are a check of the test build, around
    /// each read that runs alone, and a release never sends them.
    exchanges: usize,
    transactions: usize,
}

fn sent(messages: &[WireMessage]) -> Sent {
    let count_of = |wanted: &WireMessage| messages.iter().filter(|seen| *seen == wanted).count();
    let left_out: usize = [PING_SQL, ReadOnlyProof::On.sql(), ReadOnlyProof::Off.sql()]
        .into_iter()
        .map(|text| count_of(&WireMessage::SimpleQuery(text.to_owned())))
        .sum();
    let exchanges = count_of(&WireMessage::ReadyForQuery) - left_out;
    let transactions = messages
        .iter()
        .filter(|message| match message {
            WireMessage::SimpleQuery(text) => {
                text.starts_with("BEGIN") || text.starts_with("START TRANSACTION")
            }
            WireMessage::Sync | WireMessage::ReadyForQuery => false,
        })
        .count();
    Sent {
        exchanges,
        transactions,
    }
}

/// The URL of `database` through a recorder.
async fn recorded(database: &TestDatabase) -> (WireRecorder, String) {
    let recorder = WireRecorder::start(server_address(database.url()).await).await;
    let url = proxied_url(database.url(), recorder.address());
    (recorder, url)
}

/// The registration of the worker of a test runtime with the definitions of the
/// fixture.
fn registration_at(url: &str) -> RegistrationRequest {
    let checked = checked_inputs_of(
        definitions(),
        url,
        &StandIns::new(),
        crate::client::GiveUpAfter::default(),
    )
    .expect("the fixture passes the check")
    .checked;
    let plan = plan_of(url).expect("the plan of the test database");
    let queues = queues_of(checked.definitions().queues.clone());
    let inputs = BootInputs {
        plan: &plan,
        url,
        definitions: checked.definitions(),
        queues: &queues,
        wake_up_crash_limit: 3,
        codec: None,
    };
    registration_of(&inputs)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_create_of_a_runtime_goes_to_the_server_an_exact_number_of_times() {
    let database = TestDatabase::create_empty().await;
    let (recorder, url) = recorded(&database).await;
    let runtime = TestRuntime::create(definitions(), &url)
        .await
        .expect("a runtime");
    let create = sent(&recorder.take());
    runtime.close().await.expect("close");
    // It holds the partitions of a first boot: see the counts of the boot below.
    let expected = Sent {
        exchanges: 1_397,
        transactions: 111,
    };
    assert_eq!(create, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_boot_of_a_worker_goes_to_the_server_an_exact_number_of_times() {
    let database = perennial_core_store::test_support::installed_database().await;
    let (recorder, url) = recorded(&database).await;
    let request = registration_at(&url);
    let pool = session_core_pool_for_test_url(&url, 4);
    let of_a_new_registry = (
        Sent {
            exchanges: 710,
            transactions: 1,
        },
        // Each class partition and each leaf is made in a transaction of its own, with six
        // exchanges. A fact table of the workflow class has one class partition and four leaves:
        // a table more or less changes this by 5 transactions and 30 exchanges.
        Sent {
            exchanges: 648,
            transactions: 108,
        },
    );
    let of_a_registry_that_stands = (
        Sent {
            exchanges: 368,
            transactions: 1,
        },
        Sent {
            exchanges: 9,
            transactions: 1,
        },
    );
    for (registry, (registration, partitions)) in [
        ("a new registry", of_a_new_registry),
        ("a registry that stands", of_a_registry_that_stands),
    ] {
        let mut client = connect(&url).await;
        let _connected = recorder.take();
        register_worker(&mut client, &request)
            .await
            .expect("register");
        assert_eq!(
            sent(&recorder.take()),
            registration,
            "registration, {registry}"
        );
        ensure_partition_coverage_at_boot(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("cover");
        assert_eq!(sent(&recorder.take()), partitions, "partitions, {registry}");
    }
    pool.close();
}
