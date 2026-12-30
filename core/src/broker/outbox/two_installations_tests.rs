//! Live PostgreSQL tests of one outbox table that two installations name: two
//! services, each with a Perennial database of its own, share a business
//! database and leave the schema of its outbox at the default. The table
//! belongs to the installation that installed it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{
    call_answer_outbox, install_app_outbox, outbox_send_in_tx, verify_separate_app_database,
    AppOutbox, CallAnswerOutcome, DeferredCallRecord, OutboxError, OutboxInstallState,
    FIXTURE_RETENTION,
};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::test_support::TestDatabase;
use crate::worker::relay::{relay_app_outbox, RelayError};
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::RELAY_BATCH;

/// Two installations and the app database that both name, with the outbox table
/// that the first one installed.
struct World {
    owner: TaskSendFixture,
    other: CorePool,
    _other_db: TestDatabase,
    app_db: TestDatabase,
    app_pool: CorePool,
    outbox: AppOutbox,
}

impl World {
    async fn new() -> Self {
        let owner = TaskSendFixture::new().await;
        let other_db = crate::test_support::installed_database().await;
        let other = session_core_pool_for_test_url(other_db.url(), 2);
        // The databases of the tests are copies of one template, so both have
        // its installation id until the reset of one of them.
        other_db
            .client()
            .batch_execute(
                "SELECT perennial.perennial_reset_installation(i.installation_id) \
                 FROM perennial.perennial_installation AS i",
            )
            .await
            .expect("give the second installation an id of its own");
        let app_db = TestDatabase::create_empty().await;
        let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
        let sales = AppDatabaseName::parse("sales").expect("a database name");
        let outbox = AppOutbox::in_public_schema_without_notice(sales);
        let installed = install_app_outbox(&owner.core, &app_pool, &outbox, StatementLog::Off)
            .await
            .expect("the owner installs the outbox table");
        assert_eq!(installed, OutboxInstallState::Installed);
        Self {
            owner,
            other,
            _other_db: other_db,
            app_db,
            app_pool,
            outbox,
        }
    }

    /// Commits a send of the owner in a transaction on the app database.
    async fn commit_send_of_the_owner(&self) -> DeferredCallRecord {
        let class = self.owner.period_14d_class;
        let item = TaskSendItem::new("plain_task", class, b"{}".to_vec());
        let send = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
        let deadline = self.app_pool.caller_work_deadline();
        let check_table = &self.outbox.statements().check_table;
        let mut conn = checkout_batch(&self.app_pool, check_table, deadline)
            .await
            .expect("a connection on the app database");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin the caller's transaction");
        let (log, outbox) = (StatementLog::Off, &self.outbox);
        let call = outbox_send_in_tx(&mut tx, log, outbox, &send, FIXTURE_RETENTION, deadline)
            .await
            .expect("the outbox send");
        tx.commit(deadline).await.expect("commit the caller");
        call
    }

    async fn queued_calls(&self) -> i64 {
        self.app_db
            .client()
            .query_one("SELECT count(*) FROM public.perennial_app_outbox", &[])
            .await
            .expect("count the queued calls")
            .get(0)
    }
}

#[tokio::test]
async fn the_install_of_another_installation_is_refused_at_an_outbox_table_that_has_an_owner() {
    let w = World::new().await;
    let log = StatementLog::Off;

    let other = install_app_outbox(&w.other, &w.app_pool, &w.outbox, log).await;

    assert!(
        matches!(other, Err(OutboxError::OutboxOfAnotherInstallation { .. })),
        "the outbox table belongs to another installation: {other:?}"
    );
    let owner = install_app_outbox(&w.owner.core, &w.app_pool, &w.outbox, log)
        .await
        .expect("the owner finds its table");
    assert_eq!(owner, OutboxInstallState::AlreadyCurrent);
}

#[tokio::test]
async fn the_boot_check_of_another_installation_is_refused_at_an_outbox_table_that_has_an_owner() {
    let w = World::new().await;
    let log = StatementLog::Off;

    let other = verify_separate_app_database(&w.other, &w.app_pool, &w.outbox, log).await;

    assert!(
        matches!(other, Err(OutboxError::OutboxOfAnotherInstallation { .. })),
        "a worker of another installation would relay the calls of the owner: {other:?}"
    );
    verify_separate_app_database(&w.owner.core, &w.app_pool, &w.outbox, log)
        .await
        .expect("a worker of the owner relays its calls");
}

#[tokio::test]
async fn a_relay_of_another_installation_leaves_the_calls_of_the_owner_in_the_outbox() {
    let w = World::new().await;
    let call = w.commit_send_of_the_owner().await;
    let (log, pool, outbox) = (StatementLog::Off, &w.app_pool, &w.outbox);

    let relayed = relay_app_outbox(&w.other, pool, outbox, log, None, None, RELAY_BATCH).await;

    assert!(
        matches!(
            relayed,
            Err(RelayError::Outbox(
                OutboxError::OutboxOfAnotherInstallation { .. }
            ))
        ),
        "{relayed:?}"
    );
    assert_eq!(
        w.queued_calls().await,
        1,
        "the relay of another installation took no call"
    );
    let answer = call_answer_outbox(&w.owner.core, pool, log, outbox, &call).await;
    assert_eq!(
        answer.expect("the answer of the call"),
        CallAnswerOutcome::NotYetApplied
    );
}

/// An outbox that was created from the DDL text has no owner. The relay that
/// finds the first call takes it, and from then on it belongs to that
/// installation alone.
#[tokio::test]
async fn an_outbox_without_an_owner_goes_to_the_first_relay_that_finds_a_call() {
    let w = World::new().await;
    let _dropped = w
        .app_db
        .client()
        .execute("DELETE FROM public.perennial_app_outbox_owner", &[])
        .await
        .expect("take the owner away");
    let _call = w.commit_send_of_the_owner().await;
    let (log, pool, outbox) = (StatementLog::Off, &w.app_pool, &w.outbox);

    let relayed = relay_app_outbox(&w.owner.core, pool, outbox, log, None, None, RELAY_BATCH).await;

    assert!(relayed.is_ok(), "{relayed:?}");
    assert_eq!(w.queued_calls().await, 0, "the owner relayed its call");
    let other = verify_separate_app_database(&w.other, pool, outbox, log).await;
    assert!(
        matches!(other, Err(OutboxError::OutboxOfAnotherInstallation { .. })),
        "{other:?}"
    );
}
