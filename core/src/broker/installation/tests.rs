use uuid::Uuid;

use super::*;
use crate::broker::enqueue_history_tests::migrated_pool;
use crate::broker::PostgresBroker;
use crate::core::task::send_in::FoundInstallation;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::TestDatabase;
use crate::ClientFamily;

const OPERATOR_ID: InstallationId = InstallationId::from_uuid(Uuid::from_u128(0x0001));
const STORED_ID: Uuid = Uuid::from_u128(0x0002);

/// A database URL whose port accepts no connection (port 1 on the loopback
/// address): a statement on it fails before it is sent.
const UNREACHABLE_URL: &str = "postgresql://postgres@127.0.0.1:1/postgres";

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

#[test]
fn an_id_prints_as_the_canonical_uuid_text() {
    let id = InstallationId::from_uuid(
        Uuid::parse_str("0193C3F2-7A3B-4C1D-8E9F-0A1B2C3D4E5F").expect("a UUID"),
    );
    assert_eq!(id.to_string(), "0193c3f2-7a3b-4c1d-8e9f-0a1b2c3d4e5f");
    assert_eq!(InstallationId::from_uuid(id.as_uuid()), id);
}

/// The `installation id:` value of `check --live` for each state.
#[test]
fn each_recorded_state_has_its_check_text() {
    assert_eq!(
        RecordedInstallation::Recorded(OPERATOR_ID).to_string(),
        "00000000-0000-0000-0000-000000000001"
    );
    assert_eq!(
        RecordedInstallation::NotRecorded.to_string(),
        "not recorded (horsies_installation holds no row)"
    );
    assert_eq!(
        RecordedInstallation::NoInstallationTable.to_string(),
        "none (no horsies_installation table: the schema is not installed, or it is older than \
         this build)"
    );
}

#[test]
fn each_reset_row_of_the_contract_decodes() {
    assert_eq!(
        reset_answer("RESET", Some(STORED_ID), OPERATOR_ID),
        Ok(InstallationReset::Reset {
            previous: OPERATOR_ID,
            current: InstallationId::from_uuid(STORED_ID),
        })
    );
    assert_eq!(
        reset_answer("CURRENT_DIFFERS", Some(STORED_ID), OPERATOR_ID),
        Ok(InstallationReset::CurrentDiffers {
            stored: InstallationId::from_uuid(STORED_ID),
        })
    );
    assert_eq!(
        reset_answer("NOT_RECORDED", None, OPERATOR_ID),
        Ok(InstallationReset::NotRecorded)
    );
}

/// The handle keeps the found id only when its own database holds it; every
/// other stored state leaves the refusal of the statement standing.
#[test]
fn a_recheck_resets_only_when_the_own_database_holds_the_found_id() {
    let found = InstallationId::from_uuid(STORED_ID);
    assert_eq!(
        recheck_answer(found, RecordedInstallation::Recorded(found)),
        InstallationRecheck::Reset { current: found }
    );
    for stored in [
        RecordedInstallation::Recorded(OPERATOR_ID),
        RecordedInstallation::NotRecorded,
        RecordedInstallation::NoInstallationTable,
    ] {
        assert_eq!(
            recheck_answer(found, stored),
            InstallationRecheck::Differs,
            "{stored:?}"
        );
    }
}

#[test]
fn a_reset_row_outside_the_contract_is_refused() {
    for (outcome, id) in [
        ("RESET", None),
        ("CURRENT_DIFFERS", None),
        ("NOT_RECORDED", Some(STORED_ID)),
        ("reset", Some(STORED_ID)),
        ("", None),
    ] {
        let refused = reset_answer(outcome, id, OPERATOR_ID).expect_err("outside the contract");
        assert!(!refused.is_empty(), "{outcome:?} {id:?}");
    }
}

#[test]
fn only_a_failed_statement_can_clear() {
    let lost = InstallationQueryFailure::Statement(StatementFailure::NotSent {
        statement: "read_installation",
        cause: crate::db::NotSentCause::ConnectionClosed,
    });
    assert_eq!(lost.transience(), Transience::Transient);
    let undecodable = InstallationQueryFailure::RowUndecodable(RowDecodeError::NoRow {
        statement: "reset_installation",
    });
    assert_eq!(undecodable.transience(), Transience::Permanent);
}

#[test]
fn each_failure_of_a_reset_says_whether_the_id_may_have_changed() {
    use crate::db::{CancelRequestOutcome, UnknownOutcomeCause};
    use std::time::Duration;

    let not_sent = InstallationQueryFailure::Statement(StatementFailure::NotSent {
        statement: "reset_installation",
        cause: crate::db::NotSentCause::ConnectionClosed,
    });
    assert_eq!(not_sent.reset_state(), ResetAfterFailure::NothingChanged);
    let unknown = InstallationQueryFailure::Statement(StatementFailure::OutcomeUnknown {
        statement: "reset_installation",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: Duration::from_secs(1),
            grace: Duration::from_secs(1),
            cancel: CancelRequestOutcome::Sent,
        },
    });
    assert_eq!(unknown.reset_state(), ResetAfterFailure::MayHaveCommitted);
    let undecodable = InstallationQueryFailure::RowUndecodable(RowDecodeError::NoRow {
        statement: "reset_installation",
    });
    assert_eq!(
        undecodable.reset_state(),
        ResetAfterFailure::MayHaveCommitted
    );
}

// ---------------------------------------------------------------------------
// Database
// ---------------------------------------------------------------------------

async fn stored_id(pool: &TestPool) -> Uuid {
    sql::query_scalar("SELECT installation_id FROM horsies_installation")
        .fetch_one(pool)
        .await
        .expect("read the installation row")
}

/// The handle reads the stored id and keeps it: after the row changes
/// outside the handle, the handle still answers the id it read.
#[tokio::test]
async fn the_handle_reads_the_stored_id_once_and_keeps_it() {
    let pool = migrated_pool().await;
    let stored = stored_id(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);

    let first = broker.installation().await.expect("read the installation");
    assert_eq!(
        first,
        RecordedInstallation::Recorded(InstallationId::from_uuid(stored))
    );

    sql::raw_sql("UPDATE horsies_installation SET installation_id = gen_random_uuid()")
        .execute(&pool)
        .await
        .expect("change the id outside the handle");
    assert_ne!(stored_id(&pool).await, stored);
    assert_eq!(broker.installation().await.expect("the kept id"), first);
    let other = PostgresBroker::from_test_url(pool.url(), ClientFamily::Python);
    assert_eq!(
        other
            .installation()
            .await
            .expect("a new handle reads again"),
        RecordedInstallation::Recorded(InstallationId::from_uuid(stored_id(&pool).await))
    );
}

/// After a reset outside the handle, a recheck of the id that a statement
/// found reads the stored id again: the handle's own database holds it, so
/// the handle keeps it from then on.
#[tokio::test]
async fn a_recheck_after_a_reset_keeps_the_found_id() {
    let pool = migrated_pool().await;
    let read = InstallationId::from_uuid(stored_id(&pool).await);
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    assert_eq!(
        broker.installation().await.expect("read"),
        RecordedInstallation::Recorded(read)
    );
    sql::raw_sql("UPDATE horsies_installation SET installation_id = gen_random_uuid()")
        .execute(&pool)
        .await
        .expect("reset the id outside the handle");
    let reset = InstallationId::from_uuid(stored_id(&pool).await);

    assert_eq!(
        broker
            .recheck_installation(FoundInstallation::Recorded(reset))
            .await
            .expect("recheck"),
        InstallationRecheck::Reset { current: reset }
    );
    assert_eq!(
        broker.installation().await.expect("the kept id"),
        RecordedInstallation::Recorded(reset)
    );
}

/// A recheck of an id that the handle's own database does not hold answers
/// `Differs`, and the handle keeps the id that it read.
#[tokio::test]
async fn a_recheck_of_an_id_that_the_own_database_does_not_hold_keeps_the_id() {
    let pool = migrated_pool().await;
    let read = InstallationId::from_uuid(stored_id(&pool).await);
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    assert_eq!(
        broker.installation().await.expect("read"),
        RecordedInstallation::Recorded(read)
    );
    let elsewhere = InstallationId::from_uuid(Uuid::new_v4());

    assert_eq!(
        broker
            .recheck_installation(FoundInstallation::Recorded(elsewhere))
            .await
            .expect("recheck"),
        InstallationRecheck::Differs
    );
    assert_eq!(
        broker.installation().await.expect("the kept id"),
        RecordedInstallation::Recorded(read)
    );
}

/// A statement that found no installation row is not rechecked: a reset never
/// removes the row. The broker's address accepts no connection, so a read
/// would fail.
#[tokio::test]
async fn a_recheck_of_no_found_row_answers_differs_with_no_read() {
    let broker = PostgresBroker::from_test_url(UNREACHABLE_URL, ClientFamily::Rust);

    assert_eq!(
        broker
            .recheck_installation(FoundInstallation::NotRecorded)
            .await
            .expect("no read runs"),
        InstallationRecheck::Differs
    );
}

/// A table with no row answers `NotRecorded`, which the handle does not
/// keep: once the row is back, the next call reads it.
#[tokio::test]
async fn a_table_with_no_row_is_not_recorded_and_is_read_again() {
    let pool = migrated_pool().await;
    let stored = stored_id(&pool).await;
    sql::raw_sql("DELETE FROM horsies_installation")
        .execute(&pool)
        .await
        .expect("delete the row");
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);

    assert_eq!(
        broker.installation().await.expect("read"),
        RecordedInstallation::NotRecorded
    );

    sql::query(
        "INSERT INTO horsies_installation (only_row, installation_id, recorded_at)
         VALUES (true, $1, now())",
    )
    .bind(stored)
    .execute(&pool)
    .await
    .expect("write the row back");
    assert_eq!(
        broker.installation().await.expect("read again"),
        RecordedInstallation::Recorded(InstallationId::from_uuid(stored))
    );
}

/// A database with no horsies schema answers `NoInstallationTable` for the
/// read and for the reset; neither writes anything.
#[tokio::test]
async fn a_database_without_the_schema_has_no_installation_table() {
    let database = TestDatabase::create_empty().await;
    let broker = PostgresBroker::from_test_url(database.url(), ClientFamily::Rust);

    assert_eq!(
        broker.installation().await.expect("read"),
        RecordedInstallation::NoInstallationTable
    );
    assert_eq!(
        broker.reset_installation(OPERATOR_ID).await.expect("reset"),
        InstallationReset::NoInstallationTable
    );
    let tables: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_class WHERE relname LIKE 'horsies%'",
            &[],
        )
        .await
        .expect("count horsies relations")
        .get(0);
    assert_eq!(tables, 0);
    drop(broker);
    database.drop().await;
}

/// A reset of the stored id writes a new id, and the handle keeps it; a
/// repeat of the same reset answers `CurrentDiffers` with the new id and
/// writes nothing.
#[tokio::test]
async fn a_reset_of_the_stored_id_writes_a_new_id_once() {
    let pool = migrated_pool().await;
    let stored = InstallationId::from_uuid(stored_id(&pool).await);
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Rust);
    assert_eq!(
        broker.installation().await.expect("read"),
        RecordedInstallation::Recorded(stored)
    );

    let reset = broker.reset_installation(stored).await.expect("reset");
    let InstallationReset::Reset { previous, current } = reset else {
        panic!("expected Reset, got {reset:?}");
    };
    assert_eq!(previous, stored);
    assert_ne!(current, stored);
    assert_eq!(current.as_uuid(), stored_id(&pool).await);
    assert_eq!(
        broker.installation().await.expect("the kept id"),
        RecordedInstallation::Recorded(current)
    );

    assert_eq!(
        broker.reset_installation(stored).await.expect("repeat"),
        InstallationReset::CurrentDiffers { stored: current }
    );
    assert_eq!(stored_id(&pool).await, current.as_uuid());
}

/// A reset that names another id answers `CurrentDiffers` with the stored
/// id; a table with no row answers `NotRecorded`. Neither writes.
#[tokio::test]
async fn a_reset_of_another_id_or_of_no_row_writes_nothing() {
    let pool = migrated_pool().await;
    let stored = stored_id(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), ClientFamily::Python);

    assert_eq!(
        broker.reset_installation(OPERATOR_ID).await.expect("reset"),
        InstallationReset::CurrentDiffers {
            stored: InstallationId::from_uuid(stored),
        }
    );
    assert_eq!(stored_id(&pool).await, stored);

    sql::raw_sql("DELETE FROM horsies_installation")
        .execute(&pool)
        .await
        .expect("delete the row");
    assert_eq!(
        broker
            .reset_installation(InstallationId::from_uuid(stored))
            .await
            .expect("reset"),
        InstallationReset::NotRecorded
    );
    let rows: i64 = sql::query_scalar("SELECT count(*) FROM horsies_installation")
        .fetch_one(&pool)
        .await
        .expect("count rows");
    assert_eq!(rows, 0);
}
