//! The release line check at the first operation: the decision table per
//! role and schema mode (pure), the check over a scripted port, and the
//! check on a database.

use super::*;
use crate::broker::connect::{connect_process, ConnectingProcess, ProcessConnectError};
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::release_line::RELEASE_LINE;
use crate::manifest::SchemaMode;
use crate::test_support::sql;
use crate::test_support::{begin_advance_past_this_build, migrated_pool, TestDatabase};

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).unwrap()
}

/// The build line of the pure cases.
const OWN: i32 = 2;

fn stored(stage: LineStage) -> LineReading {
    LineReading::Stored { stage }
}

fn not_yet(stored: StoredLine) -> LineVerdict {
    LineVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
        stored,
        own_line: line(OWN),
    })
}

fn newer(stored: LineStage) -> LineVerdict {
    LineVerdict::Refuse(ReleaseLineRefusal::Newer {
        stored,
        own_line: line(OWN),
    })
}

fn superseded(to: i32) -> LineVerdict {
    LineVerdict::Refuse(ReleaseLineRefusal::Superseded {
        own_line: line(OWN),
        to: line(to),
    })
}

/// Every row of the decision table with a stored stage, for a build of line
/// 2, with the verdict of a worker and of another process. The schema mode
/// does not change these rows.
fn stored_rows() -> Vec<(LineReading, LineVerdict, LineVerdict)> {
    let settled_own = LineStage::Settled { line: line(2) };
    let settled_older = LineStage::Settled { line: line(1) };
    let settled_newer = LineStage::Settled { line: line(3) };
    let requested_own = LineStage::AdvanceRequested {
        from: line(2),
        to: line(3),
    };
    let requested_older = LineStage::AdvanceRequested {
        from: line(1),
        to: line(2),
    };
    let requested_newer = LineStage::AdvanceRequested {
        from: line(3),
        to: line(4),
    };
    let migrating_own = LineStage::Migrating {
        from: line(2),
        to: line(3),
    };
    // From a line below the build's line to the build's line: no process of
    // this build finishes an advance, so it is not yet advanced.
    let migrating_to_own = LineStage::Migrating {
        from: line(1),
        to: line(2),
    };
    let migrating_older_elsewhere = LineStage::Migrating {
        from: line(1),
        to: line(3),
    };
    let migrating_newer = LineStage::Migrating {
        from: line(3),
        to: line(4),
    };
    let stage = StoredLine::Stage;
    vec![
        (
            stored(settled_own),
            LineVerdict::Current,
            LineVerdict::Current,
        ),
        (
            stored(settled_older),
            not_yet(stage(settled_older)),
            not_yet(stage(settled_older)),
        ),
        (
            stored(settled_newer),
            newer(settled_newer),
            newer(settled_newer),
        ),
        // The drain of the build's own line: only a worker stops.
        (stored(requested_own), superseded(3), LineVerdict::Current),
        (
            stored(requested_older),
            not_yet(stage(requested_older)),
            not_yet(stage(requested_older)),
        ),
        (
            stored(requested_newer),
            newer(requested_newer),
            newer(requested_newer),
        ),
        (stored(migrating_own), superseded(3), superseded(3)),
        (
            stored(migrating_to_own),
            not_yet(stage(migrating_to_own)),
            not_yet(stage(migrating_to_own)),
        ),
        (
            stored(migrating_older_elsewhere),
            not_yet(stage(migrating_older_elsewhere)),
            not_yet(stage(migrating_older_elsewhere)),
        ),
        (
            stored(migrating_newer),
            newer(migrating_newer),
            newer(migrating_newer),
        ),
    ]
}

// ---------------------------------------------------------------------------
// The decision table
// ---------------------------------------------------------------------------

/// `MigrateAndValidate`: every row of the table, for a worker and for
/// another process. No settled line and no line table continue: the
/// install creates the table and settles the build's line.
#[test]
fn the_decision_of_an_installing_process_follows_every_row_of_the_table() {
    let own = line(OWN);
    let mode = LineCheckMode::Install;
    for (reading, worker, other) in stored_rows() {
        assert_eq!(
            line_verdict(reading, own, LineRole::Worker, mode),
            worker,
            "worker, {reading:?}"
        );
        assert_eq!(
            line_verdict(reading, own, LineRole::Other, mode),
            other,
            "other, {reading:?}"
        );
    }
    for role in [LineRole::Worker, LineRole::Other] {
        for reading in [LineReading::NoSchema, LineReading::NotSettled] {
            assert_eq!(
                line_verdict(reading, own, role, mode),
                LineVerdict::Current,
                "{role:?}, {reading:?}"
            );
        }
    }
}

/// A horsies schema with no release line table (a chain before the release
/// line) refuses every process, in both modes. An empty database admits an
/// install only.
#[test]
fn a_schema_before_the_release_line_refuses_every_process_and_an_empty_database_an_observer() {
    let own = line(OWN);
    for role in [LineRole::Worker, LineRole::Other] {
        for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
            assert_eq!(
                line_verdict(LineReading::SchemaBeforeLine, own, role, mode),
                not_yet(StoredLine::SchemaBeforeLine),
                "{role:?}, {mode:?}"
            );
        }
        assert_eq!(
            line_verdict(LineReading::NoSchema, own, role, LineCheckMode::Install),
            LineVerdict::Current,
            "{role:?}"
        );
        assert_eq!(
            line_verdict(LineReading::NoSchema, own, role, LineCheckMode::NoInstall),
            not_yet(StoredLine::NoSchema),
            "{role:?}"
        );
    }
}

/// `ObserveOnly` and `AssumeInitialized`: the rows with a stored stage are
/// those of the installing mode; a database with no line table or no
/// settled line refuses the process as not yet advanced, since nothing
/// installs there.
#[test]
fn the_decision_of_a_process_that_does_not_install_refuses_where_no_line_settled() {
    let own = line(OWN);
    let mode = LineCheckMode::NoInstall;
    for (reading, worker, other) in stored_rows() {
        assert_eq!(
            line_verdict(reading, own, LineRole::Worker, mode),
            worker,
            "worker, {reading:?}"
        );
        assert_eq!(
            line_verdict(reading, own, LineRole::Other, mode),
            other,
            "other, {reading:?}"
        );
    }
    for role in [LineRole::Worker, LineRole::Other] {
        for (reading, stored) in [
            (LineReading::NoSchema, StoredLine::NoSchema),
            (LineReading::SchemaBeforeLine, StoredLine::SchemaBeforeLine),
        ] {
            assert_eq!(
                line_verdict(reading, own, role, mode),
                not_yet(stored),
                "{role:?}, {reading:?}"
            );
        }
        assert_eq!(
            line_verdict(LineReading::NotSettled, own, role, mode),
            not_yet(StoredLine::Stage(LineStage::NotSettled)),
            "{role:?}"
        );
    }
}

/// A reading with no settled line decides before the install lock only when
/// it admits the process; when it refuses the process (a schema before the
/// release line, or no line for a process that does not install), the check
/// reads again under the install lock. A stored stage always decides.
#[test]
fn a_reading_with_no_settled_line_that_refuses_is_read_again_under_the_install_lock() {
    let own = line(OWN);
    let again = ReadingBeforeLock::ReadAgainUnderLock;
    let decides = ReadingBeforeLock::Decides;
    for role in [LineRole::Worker, LineRole::Other] {
        for (reading, mode, expected) in [
            (LineReading::NoSchema, LineCheckMode::Install, decides),
            (LineReading::NotSettled, LineCheckMode::Install, decides),
            (LineReading::SchemaBeforeLine, LineCheckMode::Install, again),
            (LineReading::NoSchema, LineCheckMode::NoInstall, again),
            (LineReading::NotSettled, LineCheckMode::NoInstall, again),
            (
                LineReading::SchemaBeforeLine,
                LineCheckMode::NoInstall,
                again,
            ),
        ] {
            assert_eq!(
                reading_before_lock(reading, own, role, mode),
                expected,
                "{role:?}, {reading:?}, {mode:?}"
            );
        }
        for (reading, _worker, _other) in stored_rows() {
            for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
                assert_eq!(
                    reading_before_lock(reading, own, role, mode),
                    decides,
                    "{role:?}, {reading:?}, {mode:?}"
                );
            }
        }
    }
}

/// The read under the install lock of a process that installs waits as long
/// as an installer (the fleet lock: `INSTALL_LOCK_WAIT`); the read of a
/// process that does not install waits its request bound. Both read under
/// the lock of the installers.
#[test]
fn the_read_under_the_install_lock_waits_the_installer_wait_or_the_request_bound() {
    let installers = InstallLockPlan::fleet();
    let request_bound = Duration::from_secs(1);
    assert_eq!(
        installers,
        installers.waited_for(crate::broker::migrations::INSTALL_LOCK_WAIT),
    );
    assert_eq!(
        lock_of_the_read(LineCheckMode::Install, installers, request_bound),
        installers,
    );
    assert_eq!(
        lock_of_the_read(LineCheckMode::NoInstall, installers, request_bound),
        installers.waited_for(request_bound),
    );
}

/// Each refusal names the build's line and what the check found.
#[test]
fn a_refusal_names_the_build_line_and_the_stored_line() {
    let newer = ReleaseLineRefusal::Newer {
        stored: LineStage::Settled { line: line(3) },
        own_line: line(2),
    }
    .to_string();
    assert!(
        newer.contains("release line 2") && newer.contains("release line 3"),
        "{newer}"
    );
    let not_yet = ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::SchemaBeforeLine,
        own_line: line(2),
    }
    .to_string();
    assert!(
        not_yet.contains("release line 2")
            && not_yet.contains("a horsies schema before the release line"),
        "{not_yet}"
    );
    let superseded = ReleaseLineRefusal::Superseded {
        own_line: line(2),
        to: line(3),
    }
    .to_string();
    assert!(
        superseded.contains("release line 2") && superseded.contains("release line 3"),
        "{superseded}"
    );
}

/// The read under the install lock decides as an install does: no settled
/// line and no schema continue, a schema before the line and another line
/// refuse, and the drain of the build's line supersedes a worker only.
#[test]
fn the_read_under_the_install_lock_continues_or_refuses() {
    let own = line(OWN);
    let settled_older = LineStage::Settled { line: line(1) };
    let requested_own = stored(LineStage::AdvanceRequested {
        from: own,
        to: line(3),
    });
    let cases = [
        (
            LineReading::NotSettled,
            LineRole::Other,
            LineVerdict::Current,
        ),
        (
            LineReading::NoSchema,
            LineRole::Worker,
            LineVerdict::Current,
        ),
        (
            LineReading::SchemaBeforeLine,
            LineRole::Worker,
            not_yet(StoredLine::SchemaBeforeLine),
        ),
        (
            stored(settled_older),
            LineRole::Other,
            not_yet(StoredLine::Stage(settled_older)),
        ),
        (requested_own, LineRole::Worker, superseded(3)),
        (requested_own, LineRole::Other, LineVerdict::Current),
    ];
    for (reading, role, verdict) in cases {
        assert_eq!(
            line_verdict_under_install_lock(reading, own, role),
            verdict,
            "{reading:?}, {role:?}"
        );
    }
}

/// The ledger read decides the reading of a database with no line table,
/// and no row of the stage function is no settled line.
#[test]
fn the_reading_without_a_line_table_needs_its_one_row_and_no_stage_row_is_no_settled_line() {
    assert!(matches!(
        ledger_presence_of_rows(&[]),
        Err(RowDecodeError::Shape { .. })
    ));
    assert!(matches!(
        line_reading_of_rows(&[]),
        Ok(LineReading::NotSettled)
    ));
}

/// A database with no line table is a schema before the release line when
/// it has the migration bookkeeping table, and no schema when it has none.
#[test]
fn a_database_with_no_line_table_is_a_schema_before_the_line_only_with_a_bookkeeping_table() {
    assert_eq!(reading_without_line_table(false), LineReading::NoSchema);
    assert_eq!(
        reading_without_line_table(true),
        LineReading::SchemaBeforeLine
    );
}

/// The read of the line reads the stage function, whose body reads no
/// `pg_locks`; the state function, which reads the advance holder, is not
/// read.
#[test]
fn the_line_reading_reads_the_stage_function_that_reads_no_lock_table() {
    let bookkeeping = include_str!("../../../../baseline/0000_bookkeeping.sql");
    assert_eq!(
        RELEASE_LINE_READING.sql(),
        "SELECT state, settled_line, target_line FROM horsies_release_line_stage()"
    );
    let start = bookkeeping
        .find("\nCREATE FUNCTION horsies_release_line_stage()")
        .expect("the baseline creates the stage function");
    let body = &bookkeeping[start..];
    let end = body.find("\n$$;").expect("the stage function body ends");
    assert!(!body[..end].contains("pg_locks"), "{}", &body[..end]);
    let state = bookkeeping
        .find("\nCREATE FUNCTION horsies_release_line_state()")
        .expect("the baseline creates the state function");
    assert!(
        bookkeeping[state..start].contains("pg_locks"),
        "the state function reads the holder"
    );
}

// ---------------------------------------------------------------------------
// The check over a scripted port
// ---------------------------------------------------------------------------

/// A port that answers each read and each read under the install lock from
/// its script, in order, and counts the reads. A call past the script is a
/// defect of the test.
struct ScriptedPort {
    reads: std::sync::Mutex<std::collections::VecDeque<LineReading>>,
    locked_reads: std::sync::Mutex<std::collections::VecDeque<LineReading>>,
    reads_made: std::sync::atomic::AtomicU32,
    locked_reads_made: std::sync::atomic::AtomicU32,
}

impl ScriptedPort {
    fn new(reads: Vec<LineReading>, locked_reads: Vec<LineReading>) -> Self {
        Self {
            reads: std::sync::Mutex::new(reads.into()),
            locked_reads: std::sync::Mutex::new(locked_reads.into()),
            reads_made: std::sync::atomic::AtomicU32::new(0),
            locked_reads_made: std::sync::atomic::AtomicU32::new(0),
        }
    }

    fn reads_made(&self) -> u32 {
        self.reads_made.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn locked_reads_made(&self) -> u32 {
        self.locked_reads_made
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl LineCheckPort for ScriptedPort {
    async fn read(&self) -> Result<LineReading, LineReadError> {
        let _counted = self
            .reads_made
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let next = self.reads.lock().expect("the script lock").pop_front();
        Ok(next.expect("the check read past its script"))
    }

    async fn read_under_install_lock(&self) -> Result<LineReading, LockedLineReadError> {
        let _counted = self
            .locked_reads_made
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let next = self
            .locked_reads
            .lock()
            .expect("the script lock")
            .pop_front();
        Ok(next.expect("the check read under the install lock past its script"))
    }
}

/// A reading before the install lock that does not decide is followed by one
/// read under the install lock, and that reading decides: an install that
/// ended in the meantime admits the process, and the same reading under the
/// lock refuses it. A reading that decides takes no lock.
#[tokio::test]
async fn a_reading_that_does_not_decide_is_read_again_under_the_install_lock() {
    let own = line(OWN);
    let settled_own = stored(LineStage::Settled { line: own });
    let cases = [
        (
            LineCheckMode::Install,
            LineReading::SchemaBeforeLine,
            vec![settled_own],
            Ok(()),
            1,
        ),
        (
            LineCheckMode::Install,
            LineReading::SchemaBeforeLine,
            vec![LineReading::SchemaBeforeLine],
            Err(ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::SchemaBeforeLine,
                own_line: own,
            }),
            1,
        ),
        (
            LineCheckMode::NoInstall,
            LineReading::SchemaBeforeLine,
            vec![settled_own],
            Ok(()),
            1,
        ),
        (
            LineCheckMode::NoInstall,
            LineReading::NotSettled,
            vec![settled_own],
            Ok(()),
            1,
        ),
        (
            LineCheckMode::NoInstall,
            LineReading::NoSchema,
            vec![LineReading::NoSchema],
            Err(ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::NoSchema,
                own_line: own,
            }),
            1,
        ),
        (
            LineCheckMode::Install,
            LineReading::NoSchema,
            Vec::new(),
            Ok(()),
            0,
        ),
        (LineCheckMode::NoInstall, settled_own, Vec::new(), Ok(()), 0),
    ];
    for (mode, first, under_lock, expected, locked_reads) in cases {
        for role in [LineRole::Worker, LineRole::Other] {
            let port = ScriptedPort::new(vec![first], under_lock.clone());

            let checked = run_line_check(&port, own, role, mode).await;

            let outcome = match checked {
                Ok(()) => Ok(()),
                Err(LineCheckError::Refused(refusal)) => Err(refusal),
                Err(other) => panic!("{mode:?}, {first:?}, {role:?}: {other}"),
            };
            assert_eq!(outcome, expected, "{mode:?}, {first:?}, {role:?}");
            assert_eq!(port.reads_made(), 1, "{mode:?}, {first:?}, {role:?}");
            assert_eq!(
                port.locked_reads_made(),
                locked_reads,
                "{mode:?}, {first:?}, {role:?}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// On a database
// ---------------------------------------------------------------------------

/// The stored line of `pool`: state, settled line, target line.
async fn stored_line(pool: &sql::TestPool) -> (String, i32, Option<i32>) {
    sql::query_as("SELECT state, settled_line, target_line FROM horsies_release_line")
        .fetch_one(pool)
        .await
        .expect("read the stored line")
}

/// The check of the build line `own` on the database of `url`.
async fn check(
    url: &str,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> Result<(), LineCheckError> {
    let core = core_pool_for_test_url(url);
    let checked = check_line_at_first_operation(
        &core,
        own,
        role,
        mode,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await;
    core.close();
    checked
}

fn refusal_of(checked: Result<(), LineCheckError>) -> ReleaseLineRefusal {
    match checked {
        Err(LineCheckError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn a_database_settled_at_the_build_line_admits_every_process() {
    let pool = migrated_pool().await;
    for role in [LineRole::Worker, LineRole::Other] {
        for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
            check(pool.url(), RELEASE_LINE, role, mode)
                .await
                .unwrap_or_else(|error| panic!("{role:?} {mode:?}: {error}"));
        }
    }
}

/// A build of the line after the database's line is not admitted, and a
/// build of the line before is older than the database: both are refused at
/// once, and nothing is written.
#[tokio::test]
async fn a_build_of_another_line_is_refused_at_once_in_both_directions() {
    let pool = migrated_pool().await;
    let settled = LineStage::Settled { line: RELEASE_LINE };
    let next = line(RELEASE_LINE.as_sql() + 1);

    assert_eq!(
        refusal_of(check(pool.url(), next, LineRole::Worker, LineCheckMode::Install).await),
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::Stage(settled),
            own_line: next,
        }
    );
    // The database moves to the next line; this build is then older.
    let _moved = sql::query("UPDATE horsies_release_line SET settled_line = $1")
        .bind(next.as_sql())
        .execute(&pool)
        .await
        .expect("move the stored line past this build");
    assert_eq!(
        refusal_of(
            check(
                pool.url(),
                RELEASE_LINE,
                LineRole::Other,
                LineCheckMode::NoInstall
            )
            .await
        ),
        ReleaseLineRefusal::Newer {
            stored: LineStage::Settled { line: next },
            own_line: RELEASE_LINE,
        }
    );
    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), next.as_sql(), None)
    );
}

/// An empty database has no line table and no migration bookkeeping table
/// (`LineReading::NoSchema`): an install continues (it creates the table and
/// settles this build's line), and a process that does not install is
/// refused as not yet advanced, by its read under the install lock, which no
/// install holds.
#[tokio::test]
async fn a_database_with_no_line_table_admits_an_install_only() {
    let database = TestDatabase::create_empty().await;

    let observed = check(
        database.url(),
        RELEASE_LINE,
        LineRole::Other,
        LineCheckMode::NoInstall,
    )
    .await;
    let installing = check(
        database.url(),
        RELEASE_LINE,
        LineRole::Worker,
        LineCheckMode::Install,
    )
    .await;

    assert_eq!(
        refusal_of(observed),
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::NoSchema,
            own_line: RELEASE_LINE,
        }
    );
    installing.expect("an install continues on a database with no line table");
    database.drop().await;
}

/// A database with the migration bookkeeping table and no release line
/// table (a chain that ends before the release line;
/// `LineReading::SchemaBeforeLine`) refuses an installing worker and an
/// observer as not yet advanced, by the read under the install lock, which
/// no install holds, and writes nothing.
#[tokio::test]
async fn a_schema_before_the_release_line_refuses_an_install_on_a_database() {
    let database = TestDatabase::create_empty().await;
    let client = database.connect().await;
    client
        .batch_execute(
            "CREATE TABLE horsies_migrations \
             (version bigint PRIMARY KEY, success boolean NOT NULL);
             INSERT INTO horsies_migrations VALUES (1000, true);",
        )
        .await
        .expect("a bookkeeping table of a chain before the release line");
    let mut refusals = Vec::new();
    for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
        refusals.push(refusal_of(
            check(database.url(), RELEASE_LINE, LineRole::Worker, mode).await,
        ));
    }
    let rows: i64 = client
        .query_one("SELECT count(*) FROM horsies_migrations", &[])
        .await
        .expect("read the bookkeeping rows")
        .get(0);
    drop(client);
    database.drop().await;

    for refusal in refusals {
        assert_eq!(
            refusal,
            ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::SchemaBeforeLine,
                own_line: RELEASE_LINE,
            }
        );
    }
    assert_eq!(rows, 1);
}

/// `ObserveOnly` (and `AssumeInitialized`): no schema statement runs, but the
/// connect of an app handle reads the line. A database at this build's line
/// admits the handle; a connect after an advance away from the line began is
/// refused as superseded.
#[tokio::test]
async fn an_observing_app_connect_reads_the_line_and_is_refused_once_the_line_moves_away() {
    let pool = migrated_pool().await;
    let config = crate::core::PostgresConfig::from_database_url(pool.url());
    let observe = ConnectingProcess::App {
        schema: SchemaMode::ObserveOnly,
    };
    let admitted = connect_process(&config, crate::ClientFamily::Rust, observe)
        .await
        .expect("a database at this build's line admits the handle");
    let _closed = admitted.close().await;
    begin_advance_past_this_build(&pool).await;

    let refused = connect_process(&config, crate::ClientFamily::Rust, observe)
        .await
        .err()
        .expect("the line refuses the new handle");

    assert!(
        matches!(
            refused,
            ProcessConnectError::LineCheck(LineCheckError::Refused(
                ReleaseLineRefusal::Superseded { own_line, .. }
            )) if own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
}
