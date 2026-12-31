use uuid::Uuid;

use super::*;
use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::{migrated_pool, TestDatabase};

const OPERATOR_ID: InstallationId = InstallationId::from_uuid(Uuid::from_u128(0x0001));
const STORED_ID: Uuid = Uuid::from_u128(0x0002);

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
        "not recorded (perennial_installation holds no row)"
    );
    assert_eq!(
        RecordedInstallation::NoInstallationTable.to_string(),
        "none (no perennial_installation table: the schema is not installed, or it is older than \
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
        cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
    });
    assert_eq!(lost.transience(), Transience::Transient);
    let undecodable = InstallationQueryFailure::RowUndecodable(RowDecodeError::NoRow {
        statement: "reset_installation",
    });
    assert_eq!(undecodable.transience(), Transience::Permanent);
}

#[test]
fn each_failure_of_a_reset_says_whether_the_id_may_have_changed() {
    use std::time::Duration;

    use perennial_core_db::db::{CancelRequestOutcome, UnknownOutcomeCause};

    let not_sent = InstallationQueryFailure::Statement(StatementFailure::NotSent {
        statement: "reset_installation",
        cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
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
    sql::query_scalar("SELECT installation_id FROM perennial.perennial_installation")
        .fetch_one(pool)
        .await
        .expect("read the installation row")
}

/// `read_installation_on` reads the seeded installation id and reflects later updates.
#[tokio::test]
async fn read_installation_reads_the_stored_id_and_reflects_updates() {
    let pool = migrated_pool().await;
    let stored = stored_id(&pool).await;
    let core = core_pool_for_test_url(pool.url());

    let first = read_installation_on(&core)
        .await
        .expect("read the installation");
    assert_eq!(
        first,
        RecordedInstallation::Recorded(InstallationId::from_uuid(stored))
    );

    sql::raw_sql("UPDATE perennial.perennial_installation SET installation_id = gen_random_uuid()")
        .execute(&pool)
        .await
        .expect("change the id");
    let updated = stored_id(&pool).await;
    assert_ne!(updated, stored);
    assert_eq!(
        read_installation_on(&core).await.expect("read updated id"),
        RecordedInstallation::Recorded(InstallationId::from_uuid(updated))
    );
    core.close();
}

/// A table with no row answers `NotRecorded`; once the row is back, the next
/// call reads it.
#[tokio::test]
async fn a_table_with_no_row_is_not_recorded_and_is_read_again() {
    let pool = migrated_pool().await;
    let stored = stored_id(&pool).await;
    sql::raw_sql("DELETE FROM perennial.perennial_installation")
        .execute(&pool)
        .await
        .expect("delete the row");
    let core = core_pool_for_test_url(pool.url());

    assert_eq!(
        read_installation_on(&core).await.expect("read"),
        RecordedInstallation::NotRecorded
    );

    sql::query(
        "INSERT INTO perennial.perennial_installation (only_row, installation_id, recorded_at)
         VALUES (true, $1, now())",
    )
    .bind(stored)
    .execute(&pool)
    .await
    .expect("write the row back");
    assert_eq!(
        read_installation_on(&core).await.expect("read again"),
        RecordedInstallation::Recorded(InstallationId::from_uuid(stored))
    );
    core.close();
}

/// A database with no Perennial schema answers `NoInstallationTable` for the
/// read and for the reset; neither writes anything.
#[tokio::test]
async fn a_database_without_the_schema_has_no_installation_table() {
    let database = TestDatabase::create_empty().await;
    let core = core_pool_for_test_url(database.url());

    assert_eq!(
        read_installation_on(&core).await.expect("read"),
        RecordedInstallation::NoInstallationTable
    );
    assert_eq!(
        reset_installation_on(&core, OPERATOR_ID)
            .await
            .expect("reset"),
        InstallationReset::NoInstallationTable
    );
    let tables: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_class WHERE relname LIKE 'perennial%'",
            &[],
        )
        .await
        .expect("count Perennial relations")
        .get(0);
    assert_eq!(tables, 0);
    core.close();
    database.drop().await;
}

/// A reset of the stored id writes a new id; a repeat of the same reset
/// answers `CurrentDiffers` with the new id and writes nothing.
#[tokio::test]
async fn a_reset_of_the_stored_id_writes_a_new_id_once() {
    let pool = migrated_pool().await;
    let stored = InstallationId::from_uuid(stored_id(&pool).await);
    let core = core_pool_for_test_url(pool.url());
    assert_eq!(
        read_installation_on(&core).await.expect("read"),
        RecordedInstallation::Recorded(stored)
    );

    let reset = reset_installation_on(&core, stored).await.expect("reset");
    let InstallationReset::Reset { previous, current } = reset else {
        panic!("expected Reset, got {reset:?}");
    };
    assert_eq!(previous, stored);
    assert_ne!(current, stored);
    assert_eq!(current.as_uuid(), stored_id(&pool).await);
    assert_eq!(
        read_installation_on(&core).await.expect("read new id"),
        RecordedInstallation::Recorded(current)
    );

    assert_eq!(
        reset_installation_on(&core, stored).await.expect("repeat"),
        InstallationReset::CurrentDiffers { stored: current }
    );
    assert_eq!(stored_id(&pool).await, current.as_uuid());
    core.close();
}

/// A reset that names another id answers `CurrentDiffers` with the stored
/// id; a table with no row answers `NotRecorded`. Neither writes.
#[tokio::test]
async fn a_reset_of_another_id_or_of_no_row_writes_nothing() {
    let pool = migrated_pool().await;
    let stored = stored_id(&pool).await;
    let core = core_pool_for_test_url(pool.url());

    assert_eq!(
        reset_installation_on(&core, OPERATOR_ID)
            .await
            .expect("reset"),
        InstallationReset::CurrentDiffers {
            stored: InstallationId::from_uuid(stored),
        }
    );
    assert_eq!(stored_id(&pool).await, stored);

    sql::raw_sql("DELETE FROM perennial.perennial_installation")
        .execute(&pool)
        .await
        .expect("delete the row");
    assert_eq!(
        reset_installation_on(&core, InstallationId::from_uuid(stored))
            .await
            .expect("reset"),
        InstallationReset::NotRecorded
    );
    let rows: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_installation")
        .fetch_one(&pool)
        .await
        .expect("count rows");
    assert_eq!(rows, 0);
    core.close();
}
