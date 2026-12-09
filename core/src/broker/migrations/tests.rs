use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::release_line::AdvanceHolder;
use crate::test_support::TestDatabase;

fn rule_other() -> InstallLineRule {
    InstallLineRule::FirstOperation(LineRole::Other)
}

fn baseline_checksum(form: BaselineForm) -> Vec<u8> {
    embedded_baseline(form).checksum.to_vec()
}

// ---------------------------------------------------------------------------
// Pure unit tests
// ---------------------------------------------------------------------------

#[test]
fn expected_schema_version_is_the_single_baseline_1000() {
    assert_eq!(BASELINE_MIGRATION_VERSION, 1000);
    assert_eq!(expected_schema_version(), 1000);
    assert!(advance_migration_versions().is_empty());
}

#[test]
fn embedded_baseline_files_match_core_baseline_directory() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("baseline");
    let mut on_disk: Vec<String> = std::fs::read_dir(&dir)
        .expect("read core/baseline directory")
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .into_string()
                .expect("UTF-8 file name")
        })
        .filter(|name| name.ends_with(".sql"))
        .collect();
    on_disk.sort();

    let embedded: Vec<&str> = BASELINE_SQL_FILES.to_vec();
    assert_eq!(
        on_disk, embedded,
        "core/baseline/*.sql files must exactly match BASELINE_SQL_FILES"
    );

    let tagged = migration_sql_file_texts();
    assert_eq!(tagged.len(), BASELINE_SQL_FILE_TEXTS.len());
    for ((version, name, text), (expected_name, expected_text)) in
        tagged.iter().zip(BASELINE_SQL_FILE_TEXTS.iter())
    {
        assert_eq!(*version, BASELINE_MIGRATION_VERSION);
        assert_eq!(name, expected_name);
        assert_eq!(text, expected_text);
    }
}

#[test]
fn readable_form_omits_compact_checks_and_has_distinct_checksum() {
    let readable_names: Vec<&str> = READABLE_BASELINE_SQL_FILE_TEXTS
        .iter()
        .map(|(name, _)| *name)
        .collect();
    assert_eq!(
        readable_names,
        [
            "0000_bookkeeping.sql",
            "0001_schema.sql",
            "0003_bookkeeping_helpers.sql",
            "0004_task_functions.sql",
            "0005_workflow_functions.sql",
        ]
    );
    assert_ne!(
        baseline_checksum(BaselineForm::Compact),
        baseline_checksum(BaselineForm::Readable),
        "compact and readable baseline forms must have distinct SHA-384 checksums"
    );
    assert_eq!(baseline_checksum(BaselineForm::Compact).len(), 48);
    assert_eq!(baseline_checksum(BaselineForm::Readable).len(), 48);
}

#[test]
fn install_lock_key_matches_sha256_prefix_of_fixed_name() {
    let digest = Sha256::digest(b"horsies:schema:v1");
    let mut first = [0_u8; 8];
    first.copy_from_slice(&digest[..8]);
    let expected = i64::from_be_bytes(first);
    assert_eq!(install_lock_key(), expected);
    assert_eq!(InstallLockPlan::fleet().key, expected);
    assert_eq!(InstallLockPlan::fleet().wait, INSTALL_LOCK_WAIT);
}

#[test]
fn migration_lock_wait_clamps_to_server_bounds() {
    assert_eq!(
        MigrationLockWait::within_bounds(Duration::ZERO).duration(),
        Duration::from_millis(1)
    );
    assert_eq!(
        MigrationLockWait::within_bounds(Duration::from_millis(250)).setting(),
        "250ms"
    );
    assert_eq!(
        MigrationLockWait::within_bounds(Duration::from_secs(u64::from(u32::MAX))).duration(),
        Duration::from_millis(i32::MAX as u64)
    );
}

#[test]
fn classify_handles_empty_legacy_unknown_foreign_incomplete_edited_current_and_above_chain() {
    let baseline = embedded_baseline(BaselineForm::Compact);
    let own_checksum = baseline.checksum.to_vec();

    assert_eq!(
        classify(
            SchemaFacts::NoLedger {
                schema_version_table: false,
                horsies_tables: vec![],
            },
            baseline,
        ),
        Classification::Settled(DatabaseState::Empty)
    );

    assert_eq!(
        classify(
            SchemaFacts::NoLedger {
                schema_version_table: true,
                horsies_tables: vec![
                    "horsies_schema_version".to_owned(),
                    "horsies_tasks".to_owned(),
                ],
            },
            baseline,
        ),
        Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::ZeroXPython {
            tables: vec![
                "horsies_schema_version".to_owned(),
                "horsies_tasks".to_owned(),
            ],
        }))
    );

    assert_eq!(
        classify(
            SchemaFacts::NoLedger {
                schema_version_table: false,
                horsies_tables: vec!["horsies_tasks".to_owned()],
            },
            baseline,
        ),
        Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::UnknownHorsiesObjects {
                tables: vec!["horsies_tasks".to_owned()],
            }
        ))
    );

    assert_eq!(
        classify(
            SchemaFacts::Ledger(Bookkeeping {
                applied: vec![],
                family: RecordedFamily::NotRecorded,
            }),
            baseline,
        ),
        Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::ForeignMigrations { versions: vec![] }
        ))
    );

    assert_eq!(
        classify(
            SchemaFacts::Ledger(Bookkeeping {
                applied: vec![AppliedMigration {
                    version: 999,
                    run: RecordedRun::Succeeded,
                    checksum: own_checksum.clone(),
                }],
                family: RecordedFamily::Recorded(ClientFamily::Rust),
            }),
            baseline,
        ),
        Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::ForeignMigrations {
                versions: vec![999],
            }
        ))
    );

    assert_eq!(
        classify(
            SchemaFacts::Ledger(Bookkeeping {
                applied: vec![AppliedMigration {
                    version: 1000,
                    run: RecordedRun::Failed,
                    checksum: own_checksum.clone(),
                }],
                family: RecordedFamily::Recorded(ClientFamily::Rust),
            }),
            baseline,
        ),
        Classification::Settled(DatabaseState::Unsupported(
            SchemaRefusal::MigrationIncomplete { version: 1000 }
        ))
    );

    let altered_checksum = vec![0xAA_u8; CHECKSUM_BYTES];
    assert_eq!(
        classify(
            SchemaFacts::Ledger(Bookkeeping {
                applied: vec![AppliedMigration {
                    version: 1000,
                    run: RecordedRun::Succeeded,
                    checksum: altered_checksum.clone(),
                }],
                family: RecordedFamily::Recorded(ClientFamily::Rust),
            }),
            baseline,
        ),
        Classification::Settled(DatabaseState::Unsupported(SchemaRefusal::MigrationEdited {
            version: 1000,
            stored_checksum: altered_checksum,
            own_checksum: own_checksum.clone(),
        }))
    );

    assert_eq!(
        classify(
            SchemaFacts::Ledger(Bookkeeping {
                applied: vec![AppliedMigration {
                    version: 1000,
                    run: RecordedRun::Succeeded,
                    checksum: own_checksum.clone(),
                }],
                family: RecordedFamily::Recorded(ClientFamily::Rust),
            }),
            baseline,
        ),
        Classification::Settled(DatabaseState::Current {
            family: RecordedFamily::Recorded(ClientFamily::Rust),
            later: LaterMigrations::NotRecorded,
        })
    );

    assert_eq!(
        classify(
            SchemaFacts::Ledger(Bookkeeping {
                applied: vec![
                    AppliedMigration {
                        version: 1000,
                        run: RecordedRun::Succeeded,
                        checksum: own_checksum.clone(),
                    },
                    AppliedMigration {
                        version: 1001,
                        run: RecordedRun::Succeeded,
                        checksum: vec![0x01_u8; CHECKSUM_BYTES],
                    },
                ],
                family: RecordedFamily::Recorded(ClientFamily::Rust),
            }),
            baseline,
        ),
        Classification::AboveChain {
            stored: 1001,
            family: RecordedFamily::Recorded(ClientFamily::Rust),
        }
    );
}

#[test]
fn later_migrations_admission_and_chain_beside_later_rows() {
    let own = RELEASE_LINE;
    let next = ReleaseLine::from_stored(own.as_sql() + 1).expect("next release line");

    assert_eq!(
        later_migrations_admission(
            LineReading::Stored {
                stage: LineStage::Settled { line: own },
                holder: AdvanceHolder::Abandoned,
            },
            own,
        ),
        LaterMigrationsAdmission::OwnLine
    );
    assert_eq!(
        later_migrations_admission(
            LineReading::Stored {
                stage: LineStage::AdvanceRequested {
                    from: own,
                    to: next
                },
                holder: AdvanceHolder::Live,
            },
            own,
        ),
        LaterMigrationsAdmission::OwnLine
    );
    assert_eq!(
        later_migrations_admission(
            LineReading::Stored {
                stage: LineStage::Migrating {
                    from: own,
                    to: next
                },
                holder: AdvanceHolder::Live,
            },
            own,
        ),
        LaterMigrationsAdmission::NotAdmitted
    );
    assert_eq!(
        later_migrations_admission(LineReading::NotSettled, own),
        LaterMigrationsAdmission::NotAdmitted
    );

    let baseline = embedded_baseline(BaselineForm::Compact);
    let own_checksum = baseline.checksum.to_vec();

    assert_eq!(
        chain_beside_later_rows(
            &[
                AppliedMigration {
                    version: 1000,
                    run: RecordedRun::Succeeded,
                    checksum: own_checksum.clone(),
                },
                AppliedMigration {
                    version: 1001,
                    run: RecordedRun::Succeeded,
                    checksum: vec![1_u8; CHECKSUM_BYTES],
                },
            ],
            baseline,
        ),
        ChainBesideLaterRows::ChainWithNoFailedLater
    );
    assert_eq!(
        chain_beside_later_rows(
            &[
                AppliedMigration {
                    version: 1000,
                    run: RecordedRun::Succeeded,
                    checksum: own_checksum,
                },
                AppliedMigration {
                    version: 1002,
                    run: RecordedRun::Failed,
                    checksum: vec![2_u8; CHECKSUM_BYTES],
                },
            ],
            baseline,
        ),
        ChainBesideLaterRows::LaterMigrationFailed { version: 1002 }
    );
    assert_eq!(
        chain_beside_later_rows(
            &[AppliedMigration {
                version: 1000,
                run: RecordedRun::Succeeded,
                checksum: vec![0_u8; CHECKSUM_BYTES],
            }],
            baseline,
        ),
        ChainBesideLaterRows::NotTheChain
    );
}

#[test]
fn schema_install_errors_map_cleanly_to_broker_errors() {
    let refused = BrokerError::from(SchemaInstallError::Refused(
        SchemaRefusal::MigrationIncomplete { version: 1000 },
    ));
    assert!(!refused.is_retryable());

    let other_family = BrokerError::from(SchemaInstallError::OtherFamily {
        stored: ClientFamily::Python,
        own: ClientFamily::Rust,
    });
    assert!(!other_family.is_retryable());
    assert!(other_family.to_string().contains("PYTHON"));
    assert!(other_family.to_string().contains("RUST"));

    let lock_wait = BrokerError::from(SchemaInstallError::Lock(
        InstallLockFailure::WaitBoundReached {
            waited: Duration::from_secs(5),
        },
    ));
    assert!(lock_wait.is_retryable());

    let line_changed = BrokerError::from(SchemaInstallError::ReleaseLineChanged);
    assert!(line_changed.is_retryable());
}

// ---------------------------------------------------------------------------
// PostgreSQL integration tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fresh_compact_install_creates_baseline_and_bookkeeping() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("fresh compact install succeeds");
    assert_eq!(ran, InstallRan::Migrations);

    // Migration ledger row.
    let row = database
        .client()
        .query_one(
            "SELECT version, success, checksum, execution_time FROM horsies_migrations",
            &[],
        )
        .await
        .expect("read horsies_migrations");
    assert_eq!(row.get::<_, i64>(0), BASELINE_MIGRATION_VERSION);
    assert!(row.get::<_, bool>(1));
    assert_eq!(
        row.get::<_, Vec<u8>>(2),
        baseline_checksum(BaselineForm::Compact)
    );
    assert!(row.get::<_, i64>(3) >= 0);

    // Schema version guard row.
    let guard_version: i32 = database
        .client()
        .query_one("SELECT version FROM horsies_schema_version", &[])
        .await
        .expect("read horsies_schema_version")
        .get(0);
    assert_eq!(guard_version, 1000);

    // Client family row.
    let family: String = database
        .client()
        .query_one("SELECT family FROM horsies_client_family", &[])
        .await
        .expect("read horsies_client_family")
        .get(0);
    assert_eq!(family, "RUST");

    // Installation id row (v4 UUID).
    let installation_id: Uuid = database
        .client()
        .query_one("SELECT installation_id FROM horsies_installation", &[])
        .await
        .expect("read horsies_installation")
        .get(0);
    assert_eq!(installation_id.get_version_num(), 4);

    // Release line settled at RELEASE_LINE and write fence admits it.
    let stage = database
        .client()
        .query_one(
            "SELECT state, settled_line, target_line FROM horsies_release_line_stage()",
            &[],
        )
        .await
        .expect("read release line stage");
    assert_eq!(stage.get::<_, String>(0), "SETTLED");
    assert_eq!(stage.get::<_, i32>(1), RELEASE_LINE.as_sql());
    assert_eq!(stage.get::<_, Option<i32>>(2), None);

    let fence: String = database
        .client()
        .query_one(
            "SELECT horsies_release_line_fence($1)",
            &[&RELEASE_LINE.as_sql()],
        )
        .await
        .expect("check write fence")
        .get(0);
    assert_eq!(fence, "ADMITTED");

    // Compact CHECK form applied and preserves readable comment in pg_description.
    let check_row = database
        .client()
        .query_one(
            "SELECT pg_get_constraintdef(c.oid), obj_description(c.oid, 'pg_constraint')
             FROM pg_constraint c
             WHERE c.conname = 'horsies_task_names_mode_known'",
            &[],
        )
        .await
        .expect("read compact CHECK definition");
    let def: String = check_row.get(0);
    let comment: Option<String> = check_row.get(1);
    assert!(
        def.contains("'{1,2,3}'::smallint[]"),
        "compact install should apply compact array CHECK: {def}"
    );
    assert_eq!(
        comment.as_deref(),
        Some("readable form: execution_mode IN (1, 2, 3)")
    );

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn fresh_readable_install_omits_compact_checks_and_differs_from_compact_checksum() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let ran = install_schema_with_form_on(
        &pool,
        ClientFamily::Rust,
        BaselineForm::Readable,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("fresh readable install succeeds");
    assert_eq!(ran, InstallRan::Migrations);

    let checksum: Vec<u8> = database
        .client()
        .query_one(
            "SELECT checksum FROM horsies_migrations WHERE version = 1000",
            &[],
        )
        .await
        .expect("read stored checksum")
        .get(0);
    assert_eq!(checksum, baseline_checksum(BaselineForm::Readable));

    let check_row = database
        .client()
        .query_one(
            "SELECT pg_get_constraintdef(c.oid), obj_description(c.oid, 'pg_constraint')
             FROM pg_constraint c
             WHERE c.conname = 'horsies_task_names_mode_known'",
            &[],
        )
        .await
        .expect("read readable CHECK definition");
    let def: String = check_row.get(0);
    let comment: Option<String> = check_row.get(1);
    assert!(
        !def.contains("'{1,2,3}'::smallint[]"),
        "readable install must not rewrite CHECKs into compact form: {def}"
    );
    assert_eq!(comment, None);

    // Second readable install is idempotent.
    let second = install_schema_with_form_on(
        &pool,
        ClientFamily::Rust,
        BaselineForm::Readable,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("second readable install succeeds");
    assert_eq!(second, InstallRan::NoMigration);

    // Compact install against a readable-installed DB refuses with MigrationEdited.
    let refused = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("compact install against readable DB must refuse checksum mismatch");
    assert!(
        matches!(
            refused,
            SchemaInstallError::Refused(SchemaRefusal::MigrationEdited { version: 1000, .. })
        ),
        "unexpected refusal: {refused:?}"
    );

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn second_install_is_idempotent_and_leaves_bookkeeping_unchanged() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    let first = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("first install");
    assert_eq!(first, InstallRan::Migrations);

    let before: (DateTime<Utc>, Uuid) = {
        let row = database
            .client()
            .query_one(
                "SELECT (SELECT installed_on FROM horsies_migrations WHERE version = 1000),
                        (SELECT installation_id FROM horsies_installation)",
                &[],
            )
            .await
            .expect("read before second install");
        (row.get(0), row.get(1))
    };

    let second = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("second install");
    assert_eq!(second, InstallRan::NoMigration);

    let after: (DateTime<Utc>, Uuid) = {
        let row = database
            .client()
            .query_one(
                "SELECT (SELECT installed_on FROM horsies_migrations WHERE version = 1000),
                        (SELECT installation_id FROM horsies_installation)",
                &[],
            )
            .await
            .expect("read after second install");
        (row.get(0), row.get(1))
    };
    assert_eq!(before, after);

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn checksum_mismatch_is_refused_without_modifying_database() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("initial install");

    let mutated = vec![0x55_u8; CHECKSUM_BYTES];
    database
        .client()
        .execute(
            "UPDATE horsies_migrations SET checksum = $1 WHERE version = 1000",
            &[&mutated],
        )
        .await
        .expect("mutate stored checksum");

    let error = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("mutated checksum must be refused");

    match error {
        SchemaInstallError::Refused(SchemaRefusal::MigrationEdited {
            version,
            stored_checksum,
            own_checksum,
        }) => {
            assert_eq!(version, 1000);
            assert_eq!(stored_checksum, mutated);
            assert_eq!(own_checksum, baseline_checksum(BaselineForm::Compact));
        }
        other => panic!("expected MigrationEdited refusal, got {other:?}"),
    }

    let still_mutated: Vec<u8> = database
        .client()
        .query_one(
            "SELECT checksum FROM horsies_migrations WHERE version = 1000",
            &[],
        )
        .await
        .expect("read stored checksum")
        .get(0);
    assert_eq!(still_mutated, mutated);

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn other_client_family_is_refused_without_modifying_database() {
    for stored_family in [ClientFamily::Python, ClientFamily::TypeScript] {
        let database = TestDatabase::create_empty().await;
        let pool = core_pool_for_test_url(database.url());

        let installed = install_schema_on(
            &pool,
            stored_family,
            rule_other(),
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await
        .expect("install for stored family");
        assert_eq!(installed, InstallRan::Migrations);

        let error = install_schema_on(
            &pool,
            ClientFamily::Rust,
            rule_other(),
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await
        .expect_err("different client family must be refused");

        assert!(
            matches!(
                error,
                SchemaInstallError::OtherFamily {
                    stored,
                    own: ClientFamily::Rust,
                } if stored == stored_family
            ),
            "expected OtherFamily({stored_family:?}, Rust), got {error:?}"
        );

        let recorded: String = database
            .client()
            .query_one("SELECT family FROM horsies_client_family", &[])
            .await
            .expect("read client family")
            .get(0);
        assert_eq!(recorded, stored_family.as_str());

        pool.close();
        database.drop().await;
    }
}

#[tokio::test]
async fn concurrent_install_serializes_under_install_lock() {
    let database = TestDatabase::create_empty().await;
    let pool_a = core_pool_for_test_url(database.url());
    let pool_b = core_pool_for_test_url(database.url());

    let (result_a, result_b) = tokio::join!(
        install_schema_on(
            &pool_a,
            ClientFamily::Rust,
            rule_other(),
            InstallLockPlan::fleet(),
            StatementLog::Off,
        ),
        install_schema_on(
            &pool_b,
            ClientFamily::Rust,
            rule_other(),
            InstallLockPlan::fleet(),
            StatementLog::Off,
        ),
    );
    let ran_a = result_a.expect("installer A succeeds");
    let ran_b = result_b.expect("installer B succeeds");
    assert!(
        matches!(
            (ran_a, ran_b),
            (InstallRan::Migrations, InstallRan::NoMigration)
                | (InstallRan::NoMigration, InstallRan::Migrations)
        ),
        "exactly one concurrent installer should run migrations: ({ran_a:?}, {ran_b:?})"
    );

    pool_a.close();
    pool_b.close();
    database.drop().await;
}

#[tokio::test]
async fn install_waits_for_held_lock_and_respects_wait_bound() {
    let database = TestDatabase::create_empty().await;
    let holder = database.connect().await;
    let locked: bool = holder
        .query_one("SELECT pg_try_advisory_lock($1)", &[&install_lock_key()])
        .await
        .expect("acquire install lock on holder")
        .get(0);
    assert!(locked);

    let pool = core_pool_for_test_url(database.url());
    let short_lock = InstallLockPlan::fleet().waited_for(Duration::from_millis(120));

    let error = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        short_lock,
        StatementLog::Off,
    )
    .await
    .expect_err("install must fail when lock is held past wait bound");
    assert!(
        matches!(
            error,
            SchemaInstallError::Lock(InstallLockFailure::WaitBoundReached { .. })
        ),
        "expected WaitBoundReached, got {error:?}"
    );

    let read_error = read_line_under_install_lock(&pool, short_lock, StatementLog::Off)
        .await
        .expect_err("shared lock read must also wait and time out while exclusive lock is held");
    assert!(
        matches!(read_error, LockedLineReadError::InstallLock { .. }),
        "expected LockedLineReadError::InstallLock, got {read_error:?}"
    );

    let unlocked: bool = holder
        .query_one("SELECT pg_advisory_unlock($1)", &[&install_lock_key()])
        .await
        .expect("release install lock")
        .get(0);
    assert!(unlocked);

    let installed = install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install succeeds once lock is released");
    assert_eq!(installed, InstallRan::Migrations);

    let reading = read_line_under_install_lock(&pool, InstallLockPlan::fleet(), StatementLog::Off)
        .await
        .expect("shared lock read succeeds after install");
    assert_eq!(
        reading,
        LineReading::Stored {
            stage: LineStage::Settled { line: RELEASE_LINE },
            holder: AdvanceHolder::Abandoned,
        }
    );

    pool.close();
    drop(holder);
    database.drop().await;
}

#[tokio::test]
async fn clock_wrappers_exist_and_inline_in_planner() {
    let database = TestDatabase::create_empty().await;
    let pool = core_pool_for_test_url(database.url());

    install_schema_on(
        &pool,
        ClientFamily::Rust,
        rule_other(),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("install baseline");

    let row = database
        .client()
        .query_one("SELECT horsies_now(), horsies_clock_timestamp()", &[])
        .await
        .expect("call horsies clock wrappers");
    let now_ts: DateTime<Utc> = row.get(0);
    let clock_ts: DateTime<Utc> = row.get(1);
    assert!(clock_ts >= now_ts - chrono::TimeDelta::seconds(5));

    let plan_lines: Vec<String> = database
        .client()
        .query(
            "EXPLAIN (VERBOSE, COSTS OFF) SELECT horsies_now(), horsies_clock_timestamp()",
            &[],
        )
        .await
        .expect("explain clock wrappers")
        .into_iter()
        .map(|plan_row| plan_row.get::<_, String>(0))
        .collect();
    let plan = plan_lines.join("\n");
    assert!(
        plan.contains("now()"),
        "horsies_now() must inline to now() in planner: {plan}"
    );
    assert!(
        plan.contains("clock_timestamp()"),
        "horsies_clock_timestamp() must inline to clock_timestamp() in planner: {plan}"
    );
    assert!(
        !plan.contains("horsies_now") && !plan.contains("horsies_clock_timestamp"),
        "planner output must not retain wrapper function calls: {plan}"
    );

    pool.close();
    database.drop().await;
}

#[tokio::test]
async fn task_functions_install_on_both_compact_and_readable_forms() {
    const EXPECTED_FUNCTIONS: &[&str] = &[
        "horsies_arm_wake_up",
        "horsies_begin_wake_up",
        "horsies_crash_limit_detail",
        "horsies_crash_limit_event_data",
        "horsies_end_task_run",
        "horsies_end_task_run_batch",
        "horsies_end_workflow_run",
        "horsies_enter_workflow_ending",
        "horsies_insert_version_move_refused_at_ending",
        "horsies_keep_wake_up_for_fresh_confirmation",
        "horsies_lease_expiry_pass",
        "horsies_quarantine_workflow_run",
        "horsies_release_attempt",
        "horsies_release_wake_up",
        "horsies_renew_attempt_leases",
        "horsies_return_attempt_permits",
        "horsies_return_wake_up_permits",
        "horsies_run_limit_arrive_attempt_locked",
        "horsies_run_limit_arrive_locked",
        "horsies_run_limit_arrive_wake_up_locked",
        "horsies_run_limit_grow_key",
        "horsies_run_limit_move_place_locked",
        "horsies_run_limit_next_place",
        "horsies_run_limit_remove_waiter_locked",
        "horsies_run_limit_shrink_free",
        "horsies_task_fact_leaf_name",
        "horsies_workflow_fact_leaf_name",
    ];

    for form in [BaselineForm::Compact, BaselineForm::Readable] {
        let database = TestDatabase::create_empty().await;
        let pool = core_pool_for_test_url(database.url());

        install_schema_with_form_on(
            &pool,
            ClientFamily::Rust,
            form,
            rule_other(),
            InstallLockPlan::fleet(),
            StatementLog::Off,
        )
        .await
        .expect("install baseline form");

        let rows = database
            .client()
            .query(
                "SELECT p.proname::text
                 FROM pg_proc p
                 JOIN pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'public'
                   AND p.proname = ANY($1)
                 ORDER BY p.proname",
                &[&EXPECTED_FUNCTIONS],
            )
            .await
            .expect("query installed task functions");
        let installed: Vec<String> = rows.into_iter().map(|r| r.get(0)).collect();
        let expected: Vec<String> = EXPECTED_FUNCTIONS.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(installed, expected, "form={form:?}");

        pool.close();
        database.drop().await;
    }
}
