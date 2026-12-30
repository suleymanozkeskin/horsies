//! The schema rule of the oldest-served version: the stored form
//! (`min_compatible_version`, `schema_version`), the install of a later
//! migration, and the classification of a database that is newer than the
//! build.

use super::stored_chain::store_versions_up_to;
use super::*;
use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::TestDatabase;

/// A later migration that the build of the test ships: it creates one
/// table, so a test sees whether its text ran.
fn later(version: i64, minimum: i64) -> LaterMigration {
    LaterMigration {
        version,
        min_compatible_version: minimum,
        description: "a later migration of the test",
        sql: "CREATE TABLE perennial_test_later (id integer NOT NULL);",
    }
}

/// Registers a worker row of `schema_version`; `dead` sets `dead_at`.
async fn insert_worker(database: &TestDatabase, worker_id: i32, schema_version: i64, dead: bool) {
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_workers ( \
                 worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, \
                 drain_requested_at, drain_command_id, pid, hostname, process_name, \
                 capabilities, schema_version, death_span, settle_span, claim_lease \
             ) VALUES ( \
                 $1, 0, perennial.perennial_now(), perennial.perennial_now(), \
                 CASE WHEN $3 THEN perennial.perennial_now() END, NULL, NULL, NULL, \
                 4000 + $1, 'host-' || $1::text, 'worker', '\\x00'::bytea, $2, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
             )",
            &[&worker_id, &schema_version, &dead],
        )
        .await
        .expect("insert a worker");
}

/// A database that a build with the baseline alone installed. The tests ship
/// later migrations of their own after it, with [`install_with`].
async fn installed_database() -> (TestDatabase, CorePool) {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let _ran = install_with(&pool, &[])
        .await
        .expect("the baseline installs");
    (database, pool)
}

async fn install_with(
    pool: &CorePool,
    migrations: &[LaterMigration],
) -> Result<InstallRan, SchemaInstallError> {
    install_schema_with_later_on(
        pool,
        ClientFamily::Rust,
        migrations,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
}

async fn later_table_exists(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one(
            "SELECT to_regclass('perennial.perennial_test_later') IS NOT NULL",
            &[],
        )
        .await
        .expect("read the catalog")
        .get(0)
}

async fn migration_rows(database: &TestDatabase) -> Vec<(i64, i64)> {
    database
        .client()
        .query(
            "SELECT version, min_compatible_version FROM perennial.perennial_migrations ORDER BY version",
            &[],
        )
        .await
        .expect("read the bookkeeping")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

#[tokio::test]
async fn the_baseline_row_serves_every_build_and_the_check_bounds_the_minimum() {
    let (database, pool) = installed_database().await;
    assert_eq!(migration_rows(&database).await, vec![(1, 1)]);

    let insert = |version: i64, minimum: i64| {
        let client = database.client();
        async move {
            client
                .execute(
                    "INSERT INTO perennial.perennial_migrations \
                         (version, description, installed_on, checksum, execution_time, \
                          min_compatible_version) \
                     VALUES ($1, 'bounds', now(), '\\x00'::bytea, 0, $2)",
                    &[&version, &minimum],
                )
                .await
        }
    };
    assert!(insert(2, 0).await.is_err(), "a minimum below 1 is refused");
    assert!(
        insert(2, 3).await.is_err(),
        "a minimum above the version is refused"
    );
    assert!(
        insert(2, 2).await.is_ok(),
        "a minimum at its version is accepted"
    );
    assert!(insert(3, 1).await.is_ok(), "a minimum of 1 is accepted");
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_worker_row_carries_a_schema_version_that_cannot_be_null() {
    let (database, pool) = installed_database().await;
    let nullable: String = database
        .client()
        .query_one(
            "SELECT is_nullable FROM information_schema.columns \
             WHERE table_schema = 'perennial' AND table_name = 'perennial_workers' \
               AND column_name = 'schema_version'",
            &[],
        )
        .await
        .expect("read the column")
        .get(0);
    assert_eq!(nullable, "NO");
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_later_migration_applies_when_no_live_worker_is_below_its_minimum() {
    let (database, pool) = installed_database().await;
    insert_worker(&database, 1, 1, true).await;
    insert_worker(&database, 2, 2, false).await;

    let ran = install_with(&pool, &[later(2, 2)])
        .await
        .expect("the migration applies");

    assert_eq!(ran, InstallRan::Migrations);
    assert_eq!(migration_rows(&database).await, vec![(1, 1), (2, 2)]);
    assert!(later_table_exists(&database).await);
    let again = install_with(&pool, &[later(2, 2)])
        .await
        .expect("a second install");
    assert_eq!(again, InstallRan::NoMigration);
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_later_migration_applies_beside_a_stopped_worker_of_an_older_schema_version() {
    let (database, pool) = installed_database().await;
    insert_worker(&database, 7, 1, false).await;
    database
        .client()
        .execute(
            "UPDATE perennial.perennial_workers SET stopped_at = alive_at WHERE worker_id = 7",
            &[],
        )
        .await
        .expect("stop the worker");

    let ran = install_with(&pool, &[later(2, 2)])
        .await
        .expect("a stopped worker does not block the migration");

    assert_eq!(ran, InstallRan::Migrations);
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_later_migration_is_refused_while_a_live_worker_runs_an_older_schema_version() {
    let (database, pool) = installed_database().await;
    insert_worker(&database, 7, 1, false).await;
    insert_worker(&database, 8, 1, true).await;
    insert_worker(&database, 9, 2, false).await;

    let error = install_with(&pool, &[later(2, 2)])
        .await
        .expect_err("a live worker of schema version 1 blocks the migration");

    let SchemaInstallError::Refused(refusal) = &error else {
        panic!("expected Refused, got {error:?}");
    };
    assert_eq!(
        refusal.deploy_code(),
        perennial_core_model::catalog::DeployCode::SchemaMigrationBlockedByOlderWorkers
    );
    assert_eq!(
        refusal.schema_versions(),
        Some(perennial_core_model::refusal::SchemaVersions {
            found: 1,
            build: 2,
            oldest_served: Some(2),
        })
    );
    let SchemaRefusal::LiveWorkersBelowMinimum {
        stored,
        build,
        version,
        minimum,
        workers,
    } = refusal
    else {
        panic!("expected LiveWorkersBelowMinimum, got {error:?}");
    };
    assert_eq!((*stored, *build, *version, *minimum), (1, 2, 2, 2));
    assert_eq!(workers.total, 1);
    assert_eq!(workers.named.len(), 1);
    assert_eq!(workers.named[0].worker_id, 7);
    assert_eq!(workers.named[0].hostname, "host-7");
    assert_eq!(workers.named[0].schema_version, 1);
    assert!(error.to_string().contains("worker 7 on host-7"), "{error}");
    assert!(!error.is_retryable());
    assert_eq!(
        migration_rows(&database).await,
        vec![(1, 1)],
        "nothing was recorded"
    );
    assert!(!later_table_exists(&database).await, "the text did not run");
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn a_later_migration_that_every_build_serves_applies_beside_a_live_older_worker() {
    let (database, pool) = installed_database().await;
    insert_worker(&database, 1, 1, false).await;

    let ran = install_with(&pool, &[later(2, 1)])
        .await
        .expect("an expanding migration applies");

    assert_eq!(ran, InstallRan::Migrations);
    assert_eq!(migration_rows(&database).await, vec![(1, 1), (2, 1)]);
    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn the_refusal_names_at_most_the_named_maximum_and_states_the_total() {
    let (database, pool) = installed_database().await;
    let total = LIVE_WORKERS_NAMED_MAXIMUM + 3;
    for id in 1..=i32::try_from(total).expect("a small count") {
        insert_worker(&database, id, 1, false).await;
    }

    let error = install_with(&pool, &[later(2, 2)])
        .await
        .expect_err("blocked");

    let SchemaInstallError::Refused(SchemaRefusal::LiveWorkersBelowMinimum { workers, .. }) = error
    else {
        panic!("expected LiveWorkersBelowMinimum");
    };
    assert_eq!(workers.total, total);
    assert_eq!(
        i64::try_from(workers.named.len()).expect("small"),
        LIVE_WORKERS_NAMED_MAXIMUM
    );
    assert_eq!(workers.named[0].worker_id, 1);
    pool.close();
    database.drop().await;
}

/// A build that ships only the baseline works on a database that a later
/// build migrated with a minimum it serves: no migration action, no write.
/// A database whose migration raised the minimum above the build refuses it,
/// naming the minimum.
#[tokio::test]
async fn a_build_runs_on_a_newer_database_that_admits_it_and_is_refused_by_one_that_does_not() {
    let (database, pool) = installed_database().await;
    let newer = install_with(&pool, &[later(2, 1)])
        .await
        .expect("a newer build migrates");
    assert_eq!(newer, InstallRan::Migrations);

    let ran = install_with(&pool, &[])
        .await
        .expect("the older build runs on the compatible newer database");
    assert_eq!(ran, InstallRan::NoMigration);
    assert_eq!(migration_rows(&database).await, vec![(1, 1), (2, 1)]);

    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES (3, 'breaking', now(), '\\x00'::bytea, 0, 3)",
            &[],
        )
        .await
        .expect("record a breaking version");
    let refused = install_with(&pool, &[])
        .await
        .expect_err("the breaking version refuses the older build");
    assert!(
        matches!(
            refused,
            SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
                stored: 3,
                own: 1,
                minimum: 3
            })
        ),
        "{refused:?}"
    );
    pool.close();
    database.drop().await;
}

/// The install of a build with the baseline alone, on a database that it does
/// not change.
async fn install_again(pool: &CorePool) -> Result<InstallRan, SchemaInstallError> {
    install_with(pool, &[]).await
}

#[tokio::test]
async fn an_older_build_runs_on_sixty_nine_versions_and_the_seventieth_refuses_it() {
    let (database, pool) = installed_database().await;
    store_versions_up_to(database.client(), 69, 1).await;
    let ran = install_again(&pool)
        .await
        .expect("every newer version admits the build");
    assert_eq!(ran, InstallRan::NoMigration);

    store_versions_up_to(database.client(), 70, 70).await;
    let refused = install_again(&pool)
        .await
        .expect_err("the newest version refuses the build");
    assert!(
        matches!(
            refused,
            SchemaInstallError::Refused(SchemaRefusal::SchemaNewer {
                stored: 70,
                own: 1,
                minimum: 70
            })
        ),
        "{refused:?}"
    );
    pool.close();
    database.drop().await;
}

/// A build that ships 70 migrations finds its own chain, and installs nothing twice.
#[tokio::test]
async fn a_build_of_seventy_migrations_installs_them_once() {
    let (database, pool) = installed_database().await;
    let migrations: Vec<LaterMigration> = (2..=70)
        .map(|version| LaterMigration {
            version,
            min_compatible_version: 1,
            description: "a later migration of the test",
            sql: "SELECT 1;",
        })
        .collect();
    let first = install_with(&pool, &migrations)
        .await
        .expect("the migrations apply");
    assert_eq!(first, InstallRan::Migrations);
    let second = install_with(&pool, &migrations)
        .await
        .expect("the chain is the chain of the build");
    assert_eq!(second, InstallRan::NoMigration);
    pool.close();
    database.drop().await;
}

fn minimal_worker_registration_request() -> crate::broker::registries::RegistrationRequest {
    use crate::broker::registries::{
        RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
    };
    use perennial_core_model::core::declarations::ClusterSettingsDeclaration;
    RegistrationRequest {
        worker: WorkerIdentity {
            hostname: "race-host".to_owned(),
            pid: 9001,
            process_name: "race-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 14,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: 1_000,
        },
        queues: Vec::new(),
        retention_classes: Vec::new(),
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks: Vec::new(),
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
    }
}

/// Registration takes the shared schema-registration lock and re-reads
/// `perennial_migrations`: while a breaking migration holds the exclusive lock
/// across its check and commit, a concurrent registration blocks until commit
/// and is then refused with `SchemaIncompatible` without writing a worker row.
#[tokio::test]
async fn a_worker_registration_waits_for_a_breaking_migration_and_is_refused_after_commit() {
    use crate::broker::registries::{register_worker, RegistrationError};
    use perennial_core_model::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;

    let (database, pool) = installed_database().await;
    let mut mig_client = database.connect().await;
    let mig_tx = mig_client.transaction().await.expect("mig tx");
    mig_tx
        .execute(
            "SELECT pg_advisory_xact_lock($1::integer, 0)",
            &[&LOCK_NS_SCHEMA_REGISTRATION],
        )
        .await
        .expect("acquire exclusive schema-registration lock");
    mig_tx
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES (3, 'breaking', now(), '\\x00'::bytea, 0, 3)",
            &[],
        )
        .await
        .expect("record breaking migration inside tx");

    let mut reg_client = database.connect().await;
    let reg_task = tokio::spawn(async move {
        register_worker(&mut reg_client, &minimal_worker_registration_request()).await
    });
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    assert!(
        !reg_task.is_finished(),
        "registration must block while migration holds LOCK_NS_SCHEMA_REGISTRATION"
    );

    mig_tx.commit().await.expect("commit breaking migration");
    let refused = tokio::time::timeout(std::time::Duration::from_secs(10), reg_task)
        .await
        .expect("registration finishes after migration commit")
        .expect("reg task joins")
        .expect_err("older build must be refused after breaking migration commits");
    assert!(matches!(
        refused,
        RegistrationError::SchemaIncompatible {
            found: 3,
            client: 2,
            minimum_compatible: 3
        }
    ));
    let live_workers: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workers WHERE dead_at IS NULL",
            &[],
        )
        .await
        .expect("count workers")
        .get(0);
    assert_eq!(live_workers, 0, "no older worker row may be inserted");
    pool.close();
    database.drop().await;
}

/// A breaking migration takes the exclusive schema-registration lock before its
/// live-worker check: while a worker registration holds the shared lock, the
/// migration waits until registration commits, then sees the new live worker
/// and refuses with `LiveWorkersBelowMinimum`.
#[tokio::test]
async fn a_breaking_migration_waits_for_an_in_flight_registration_and_refuses_after_commit() {
    use perennial_core_model::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;

    let (database, pool) = installed_database().await;
    let mut reg_client = database.connect().await;
    let reg_tx = reg_client.transaction().await.expect("reg tx");
    reg_tx
        .execute(
            "SELECT pg_advisory_xact_lock_shared($1::integer, 0)",
            &[&LOCK_NS_SCHEMA_REGISTRATION],
        )
        .await
        .expect("acquire shared schema-registration lock");
    reg_tx
        .execute(
            "INSERT INTO perennial.perennial_workers ( \
                 worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, \
                 drain_requested_at, drain_command_id, pid, hostname, process_name, \
                 capabilities, schema_version, death_span, settle_span, claim_lease \
             ) VALUES ( \
                 42, 0, perennial.perennial_now(), perennial.perennial_now(), NULL, NULL, NULL, NULL, \
                 4242, 'race-host', 'race-worker', '\\x00'::bytea, 1, interval '185 seconds', interval '35 seconds', interval '60 seconds' \
             )",
            &[],
        )
        .await
        .expect("insert older live worker inside registration tx");

    let mig_pool = core_pool_for_test_url(database.url());
    let mig_task = tokio::spawn(async move {
        let outcome = install_with(&mig_pool, &[later(2, 2)]).await;
        mig_pool.close();
        outcome
    });
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    assert!(
        !mig_task.is_finished(),
        "migration must wait while registration holds shared LOCK_NS_SCHEMA_REGISTRATION"
    );

    reg_tx.commit().await.expect("commit registration");
    let refused = tokio::time::timeout(std::time::Duration::from_secs(10), mig_task)
        .await
        .expect("migration finishes after registration commit")
        .expect("mig task joins")
        .expect_err("migration must see the committed older live worker and refuse");
    assert!(matches!(
        refused,
        SchemaInstallError::Refused(SchemaRefusal::LiveWorkersBelowMinimum {
            stored: 1,
            build: 2,
            version: 2,
            minimum: 2,
            ..
        })
    ));
    assert_eq!(migration_rows(&database).await, vec![(1, 1)]);
    pool.close();
    database.drop().await;
}

/// Worker beats never take `LOCK_NS_SCHEMA_REGISTRATION`, so an exclusive
/// holder on that lock never blocks beating.
#[tokio::test]
async fn worker_beats_never_take_the_schema_registration_lock() {
    use crate::worker::liveness::{write_worker_beat, BeatOutcome};
    use perennial_core_model::core::defaults::LOCK_NS_SCHEMA_REGISTRATION;

    let (database, pool) = installed_database().await;
    insert_worker(&database, 11, 1, false).await;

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
        write_worker_beat(&pool, StatementLog::Off, 11, 1, pool.caller_work_deadline()),
    )
    .await
    .expect("beat must not wait on LOCK_NS_SCHEMA_REGISTRATION")
    .expect("beat succeeds");
    assert!(matches!(beat, BeatOutcome::Alive { .. }), "{beat:?}");

    lock_tx.rollback().await.expect("release lock");
    pool.close();
    database.drop().await;
}

/// One install brings an empty database to the last version of the chain: a
/// process that does not install can connect to it at once.
#[tokio::test]
async fn an_install_into_an_empty_database_applies_the_later_migrations_too() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    let chain = [later(2, 2)];

    let first = install_with(&pool, &chain).await.expect("the install runs");
    assert_eq!(first, InstallRan::Migrations);
    assert_eq!(migration_rows(&database).await, vec![(1, 1), (2, 2)]);
    assert!(later_table_exists(&database).await);

    let second = install_with(&pool, &chain)
        .await
        .expect("the chain is there");
    assert_eq!(second, InstallRan::NoMigration);
    pool.close();
    database.drop().await;
}
