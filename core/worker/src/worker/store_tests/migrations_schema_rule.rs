//! The tests of `broker::migrations::schema_rule_tests` that use the layer worker.

use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::schema_rule_tests::{
    insert_worker, installed_database,
};
use rand::RngExt;
use sha2::Digest;

/// Worker beats never take `LOCK_NS_SCHEMA_REGISTRATION`, so an exclusive
/// holder on that lock never blocks beating.
#[tokio::test]
async fn worker_beats_never_take_the_schema_registration_lock() {
    use crate::worker::liveness::{write_worker_beat, BeatOutcome};
    use perennial_core_model::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;

    let (database, pool) = installed_database().await;
    insert_worker(&database, 11, 1, false).await;

    let own = perennial_core_store::test_support::registries::registration_of(&pool, 11).await;
    let mut locker = database.connect().await;
    let lock_tx = locker.transaction().await.expect("lock tx");
    lock_tx
        .execute(
            "SELECT pg_advisory_xact_lock($1::integer, 0)",
            &[&LOCK_NS_SCHEMA_REGISTRATION],
        )
        .await
        .expect("hold exclusive schema-registration lock");

    let beat = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        write_worker_beat(
            &pool,
            StatementLog::Off,
            own,
            1,
            pool.caller_work_deadline(),
        ),
    )
    .await
    .expect("beat must not wait on LOCK_NS_SCHEMA_REGISTRATION")
    .expect("beat succeeds");
    assert!(matches!(beat, BeatOutcome::Alive { .. }), "{beat:?}");

    lock_tx.rollback().await.expect("release lock");
    pool.close();
    database.drop().await;
}
