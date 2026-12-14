//! The schema rule of the oldest-served version: the stored form
//! (`min_compatible_version`, `schema_version`), the install of a later
//! migration, and the classification of a database that is newer than the
//! build.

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
        sql: "CREATE TABLE horsies_test_later (id integer NOT NULL);",
    }
}

/// Registers a worker row of `schema_version`; `dead` sets `dead_at`.
async fn insert_worker(database: &TestDatabase, worker_id: i32, schema_version: i64, dead: bool) {
    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_workers ( \
                 worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at, \
                 drain_requested_at, drain_command_id, pid, hostname, process_name, \
                 capabilities, schema_version \
             ) VALUES ( \
                 $1, 0, horsies.horsies_now(), horsies.horsies_now(), \
                 CASE WHEN $3 THEN horsies.horsies_now() END, NULL, NULL, NULL, \
                 4000 + $1, 'host-' || $1::text, 'worker', '\\x00'::bytea, $2 \
             )",
            &[&worker_id, &schema_version, &dead],
        )
        .await
        .expect("insert a worker");
}

async fn installed_database() -> (TestDatabase, CorePool) {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());
    install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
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
            "SELECT to_regclass('horsies.horsies_test_later') IS NOT NULL",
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
            "SELECT version, min_compatible_version FROM horsies.horsies_migrations ORDER BY version",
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
                    "INSERT INTO horsies.horsies_migrations \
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
             WHERE table_schema = 'horsies' AND table_name = 'horsies_workers' \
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
async fn a_later_migration_is_refused_while_a_live_worker_runs_an_older_schema_version() {
    let (database, pool) = installed_database().await;
    insert_worker(&database, 7, 1, false).await;
    insert_worker(&database, 8, 1, true).await;
    insert_worker(&database, 9, 2, false).await;

    let error = install_with(&pool, &[later(2, 2)])
        .await
        .expect_err("a live worker of schema version 1 blocks the migration");

    let SchemaInstallError::Refused(SchemaRefusal::LiveWorkersBelowMinimum {
        version,
        minimum,
        workers,
    }) = &error
    else {
        panic!("expected LiveWorkersBelowMinimum, got {error:?}");
    };
    assert_eq!((*version, *minimum), (2, 2));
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

    let ran = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("the older build runs on the compatible newer database");
    assert_eq!(ran, InstallRan::NoMigration);
    assert_eq!(migration_rows(&database).await, vec![(1, 1), (2, 1)]);

    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES (3, 'breaking', now(), '\\x00'::bytea, 0, 3)",
            &[],
        )
        .await
        .expect("record a breaking version");
    let refused = install_schema_on(
        &pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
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
