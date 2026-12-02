//! The release line check at the first operation: the decision table per
//! role and schema mode (pure), the check on a database, and the broker's
//! schema step in each schema mode.

use super::*;
use crate::broker::enqueue_history_tests::migrated_pool;
use crate::broker::error::BrokerError;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::release_line::RELEASE_LINE;
use crate::broker::PostgresBroker;
use crate::test_support::sql;
use crate::test_support::{
    begin_advance_past_this_build, hold_the_advance, request_advance_past_this_build, TestDatabase,
};

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).unwrap()
}

/// The build line of the pure cases.
const OWN: i32 = 2;

fn stored(stage: LineStage, holder: AdvanceHolder) -> LineReading {
    LineReading::Stored { stage, holder }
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
    let migrating_older = LineStage::Migrating {
        from: line(1),
        to: line(2),
    };
    let migrating_newer = LineStage::Migrating {
        from: line(3),
        to: line(4),
    };
    let stage = StoredLine::Stage;
    let mut rows = Vec::new();
    for holder in [AdvanceHolder::Live, AdvanceHolder::Abandoned] {
        rows.extend([
            (
                stored(settled_own, holder),
                LineVerdict::Current,
                LineVerdict::Current,
            ),
            (
                stored(settled_older, holder),
                not_yet(stage(settled_older)),
                not_yet(stage(settled_older)),
            ),
            (
                stored(settled_newer, holder),
                newer(settled_newer),
                newer(settled_newer),
            ),
            (
                stored(requested_older, holder),
                not_yet(stage(requested_older)),
                not_yet(stage(requested_older)),
            ),
            (
                stored(requested_newer, holder),
                newer(requested_newer),
                newer(requested_newer),
            ),
            (stored(migrating_own, holder), superseded(3), superseded(3)),
            (
                stored(migrating_older, holder),
                not_yet(stage(migrating_older)),
                not_yet(stage(migrating_older)),
            ),
            (
                stored(migrating_newer, holder),
                newer(migrating_newer),
                newer(migrating_newer),
            ),
        ]);
    }
    // The drain of the build's own line: only a worker stops, and only a
    // worker withdraws an abandoned request.
    rows.extend([
        (
            stored(requested_own, AdvanceHolder::Live),
            superseded(3),
            LineVerdict::Current,
        ),
        (
            stored(requested_own, AdvanceHolder::Abandoned),
            LineVerdict::Withdraw { to: line(3) },
            LineVerdict::Current,
        ),
    ]);
    rows
}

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
/// line) refuses every process, in both modes: only `horsies upgrade`
/// installs into it. An empty database admits an install only.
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

#[test]
fn each_withdraw_answer_text_is_its_answer_and_an_unknown_one_is_refused() {
    assert_eq!(
        WithdrawAnswer::decode("WITHDRAWN"),
        Ok(WithdrawAnswer::Withdrawn)
    );
    assert_eq!(
        WithdrawAnswer::decode("HOLDER_LIVE"),
        Ok(WithdrawAnswer::HolderLive)
    );
    assert_eq!(
        WithdrawAnswer::decode("MIGRATION_STARTED"),
        Ok(WithdrawAnswer::MigrationStarted)
    );
    assert_eq!(
        WithdrawAnswer::decode("NOT_REQUESTED"),
        Ok(WithdrawAnswer::NotRequested)
    );
    let unknown = WithdrawAnswer::decode("WITHDRAWN_TWICE").expect_err("an unknown answer");
    assert!(unknown.contains("\"WITHDRAWN_TWICE\""), "{unknown}");
}

#[test]
fn each_holder_text_is_its_holder_and_no_row_is_no_settled_line() {
    assert_eq!(advance_holder_of("LIVE"), Ok(AdvanceHolder::Live));
    assert_eq!(advance_holder_of("ABANDONED"), Ok(AdvanceHolder::Abandoned));
    assert!(advance_holder_of("GONE").is_err());
    assert!(matches!(
        line_reading_of_rows(&[]),
        Ok(LineReading::NotSettled)
    ));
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
            && not_yet.contains("a horsies schema before the release line")
            && not_yet.contains("run horsies upgrade with this build"),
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

// ---------------------------------------------------------------------------
// The withdraw loop, over a scripted port
// ---------------------------------------------------------------------------

/// A port that answers each read, each read under the install lock and
/// each withdraw from its script, in order, and counts the reads. A call
/// past the script is a defect of the test.
struct ScriptedPort {
    reads: std::sync::Mutex<std::collections::VecDeque<LineReading>>,
    locked_reads: std::sync::Mutex<std::collections::VecDeque<LineReading>>,
    withdraws: std::sync::Mutex<std::collections::VecDeque<WithdrawAnswer>>,
    reads_made: std::sync::atomic::AtomicU32,
    locked_reads_made: std::sync::atomic::AtomicU32,
}

impl ScriptedPort {
    fn new(reads: Vec<LineReading>, withdraws: Vec<WithdrawAnswer>) -> Self {
        Self::with_locked_reads(reads, Vec::new(), withdraws)
    }

    fn with_locked_reads(
        reads: Vec<LineReading>,
        locked_reads: Vec<LineReading>,
        withdraws: Vec<WithdrawAnswer>,
    ) -> Self {
        Self {
            reads: std::sync::Mutex::new(reads.into()),
            locked_reads: std::sync::Mutex::new(locked_reads.into()),
            withdraws: std::sync::Mutex::new(withdraws.into()),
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
    async fn read(&self) -> Result<LineReading, LineCheckError> {
        let _counted = self
            .reads_made
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let next = self.reads.lock().expect("the script lock").pop_front();
        Ok(next.expect("the check read past its script"))
    }

    async fn read_under_install_lock(&self) -> Result<LineReading, LineCheckError> {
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

    async fn withdraw(&self, to: ReleaseLine) -> Result<WithdrawAnswer, LineCheckError> {
        assert_eq!(to, line(3), "the withdraw names the target of the request");
        let next = self.withdraws.lock().expect("the script lock").pop_front();
        Ok(next.expect("the check withdrew past its script"))
    }
}

/// An abandoned request from the build line to line 3.
fn abandoned_request() -> LineReading {
    stored(
        LineStage::AdvanceRequested {
            from: line(OWN),
            to: line(3),
        },
        AdvanceHolder::Abandoned,
    )
}

/// The worker check of line 2 over `port`.
async fn worker_check(port: &ScriptedPort) -> Result<(), LineCheckError> {
    run_line_check(port, line(OWN), LineRole::Worker, LineCheckMode::Install).await
}

/// A withdraw that found no request (another worker withdrew first) reads
/// again, and the settled line of the second read admits the worker.
#[tokio::test]
async fn a_withdraw_that_found_no_request_reads_again_and_a_settled_line_admits() {
    let port = ScriptedPort::new(
        vec![
            abandoned_request(),
            stored(
                LineStage::Settled { line: line(OWN) },
                AdvanceHolder::Abandoned,
            ),
        ],
        vec![WithdrawAnswer::NotRequested],
    );

    worker_check(&port)
        .await
        .expect("the second read admits the worker");

    assert_eq!(port.reads_made(), 2);
}

/// Each of the two reads finds an abandoned request that its withdraw then
/// does not find: the check ends with `Changed` after two reads, and a later
/// start reads again.
#[tokio::test]
async fn two_withdraws_that_found_no_request_end_the_check_as_changed() {
    let port = ScriptedPort::new(
        vec![abandoned_request(), abandoned_request()],
        vec![WithdrawAnswer::NotRequested, WithdrawAnswer::NotRequested],
    );

    let checked = worker_check(&port).await;

    assert!(
        matches!(checked, Err(LineCheckError::Changed)),
        "{checked:?}"
    );
    assert_eq!(port.reads_made(), LINE_CHECK_READS);
    assert_eq!(LINE_CHECK_READS, 2);
}

/// A holder that took the advance, or migrations that started, between the
/// read and the withdraw: the worker is superseded and reads no more.
#[tokio::test]
async fn a_withdraw_that_meets_a_live_advance_supersedes_the_worker() {
    for answer in [WithdrawAnswer::HolderLive, WithdrawAnswer::MigrationStarted] {
        let port = ScriptedPort::new(vec![abandoned_request()], vec![answer]);

        let checked = worker_check(&port).await;

        assert_eq!(
            refusal_of(checked),
            ReleaseLineRefusal::Superseded {
                own_line: line(OWN),
                to: line(3),
            },
            "{answer:?}"
        );
        assert_eq!(port.reads_made(), 1, "{answer:?}");
    }
}

/// A withdraw that withdrew the request admits the worker after one read.
#[tokio::test]
async fn a_withdraw_that_withdrew_admits_the_worker() {
    let port = ScriptedPort::new(vec![abandoned_request()], vec![WithdrawAnswer::Withdrawn]);

    worker_check(&port)
        .await
        .expect("the withdraw admits the worker");

    assert_eq!(port.reads_made(), 1);
}

/// A reading before the install lock that does not decide is followed by one
/// read under the install lock, and that reading decides: a first install
/// that ended in the meantime admits the process, and the same reading
/// under the lock refuses it. A reading that decides takes no lock.
#[tokio::test]
async fn a_reading_that_does_not_decide_is_read_again_under_the_install_lock() {
    let own = line(OWN);
    let settled_own = stored(LineStage::Settled { line: own }, AdvanceHolder::Abandoned);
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
            let port = ScriptedPort::with_locked_reads(vec![first], under_lock.clone(), Vec::new());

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

/// The read under the install lock: the same table in install mode, and a
/// withdraw that the check before the lock would have run is a change.
#[test]
fn the_read_under_the_install_lock_continues_refuses_or_names_a_change() {
    let own = line(OWN);
    assert_eq!(
        line_verdict_under_install_lock(LineReading::NotSettled, own, LineRole::Other),
        LockedLineVerdict::Continue
    );
    assert_eq!(
        line_verdict_under_install_lock(LineReading::NoSchema, own, LineRole::Worker),
        LockedLineVerdict::Continue
    );
    assert_eq!(
        line_verdict_under_install_lock(LineReading::SchemaBeforeLine, own, LineRole::Worker),
        LockedLineVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::SchemaBeforeLine,
            own_line: own,
        })
    );
    let settled_older = LineStage::Settled { line: line(1) };
    assert_eq!(
        line_verdict_under_install_lock(
            stored(settled_older, AdvanceHolder::Abandoned),
            own,
            LineRole::Other,
        ),
        LockedLineVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::Stage(settled_older),
            own_line: own,
        })
    );
    assert_eq!(
        line_verdict_under_install_lock(abandoned_request(), own, LineRole::Worker),
        LockedLineVerdict::Changed
    );
    assert_eq!(
        line_verdict_under_install_lock(abandoned_request(), own, LineRole::Other),
        LockedLineVerdict::Continue
    );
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

/// The check of this build on the database of `pool`.
async fn check(
    pool: &sql::TestPool,
    own: ReleaseLine,
    role: LineRole,
    mode: LineCheckMode,
) -> Result<(), LineCheckError> {
    let core = core_pool_for_test_url(pool.url());
    let checked = check_line_at_first_operation(
        &core,
        fleet_lock_read(&core),
        own,
        role,
        mode,
        core.caller_work_deadline(),
    )
    .await;
    core.close();
    checked
}

/// The read under the install lock of every installer, on `core`.
fn fleet_lock_read(core: &CorePool) -> InstallLockRead<'_> {
    InstallLockRead {
        pool: core,
        lock: InstallLockPlan::fleet(),
        log: StatementLog::Off,
    }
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
            check(&pool, RELEASE_LINE, role, mode)
                .await
                .unwrap_or_else(|error| panic!("{role:?} {mode:?}: {error}"));
        }
    }
}

/// A worker that meets an abandoned request of its own line withdraws it
/// and continues: the database is settled at its line again, with no
/// target.
#[tokio::test]
async fn a_worker_withdraws_an_abandoned_request_of_its_line_and_continues() {
    let pool = migrated_pool().await;
    let _to = request_advance_past_this_build(&pool).await;

    check(
        &pool,
        RELEASE_LINE,
        LineRole::Worker,
        LineCheckMode::Install,
    )
    .await
    .expect("the worker continues after the withdraw");

    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql(), None)
    );
}

/// Only workers withdraw: a producer that meets an abandoned request of its
/// line continues and changes nothing.
#[tokio::test]
async fn a_producer_continues_during_a_drain_and_withdraws_nothing() {
    let pool = migrated_pool().await;
    let to = request_advance_past_this_build(&pool).await;

    for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
        check(&pool, RELEASE_LINE, LineRole::Other, mode)
            .await
            .unwrap_or_else(|error| panic!("{mode:?}: {error}"));
    }

    assert_eq!(
        stored_line(&pool).await,
        (
            "ADVANCE_REQUESTED".to_owned(),
            RELEASE_LINE.as_sql(),
            Some(to.as_sql())
        )
    );
}

/// While a running advance holds the request, a worker of the line is
/// refused at once as superseded and withdraws nothing.
#[tokio::test]
async fn a_worker_is_superseded_while_the_advance_holder_lives_and_writes_nothing() {
    let pool = migrated_pool().await;
    let to = request_advance_past_this_build(&pool).await;
    let _holder = hold_the_advance(pool.url()).await;

    let refusal = refusal_of(
        check(
            &pool,
            RELEASE_LINE,
            LineRole::Worker,
            LineCheckMode::Install,
        )
        .await,
    );

    assert_eq!(
        refusal,
        ReleaseLineRefusal::Superseded {
            own_line: RELEASE_LINE,
            to,
        }
    );
    assert_eq!(
        stored_line(&pool).await,
        (
            "ADVANCE_REQUESTED".to_owned(),
            RELEASE_LINE.as_sql(),
            Some(to.as_sql())
        )
    );
}

/// From `MIGRATING`, every process of the line is refused as superseded.
#[tokio::test]
async fn every_process_of_the_line_is_superseded_while_the_advance_migrates() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let to = line(RELEASE_LINE.as_sql() + 1);

    for role in [LineRole::Worker, LineRole::Other] {
        for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
            assert_eq!(
                refusal_of(check(&pool, RELEASE_LINE, role, mode).await),
                ReleaseLineRefusal::Superseded {
                    own_line: RELEASE_LINE,
                    to,
                },
                "{role:?} {mode:?}"
            );
        }
    }
}

/// A build of the next line on a database settled at this line is not yet
/// admitted, and a build of the line before is older than the database:
/// both are refused at once, and nothing is written.
#[tokio::test]
async fn a_build_of_another_line_is_refused_at_once_in_both_directions() {
    let pool = migrated_pool().await;
    let settled = LineStage::Settled { line: RELEASE_LINE };
    let next = line(RELEASE_LINE.as_sql() + 1);

    assert_eq!(
        refusal_of(check(&pool, next, LineRole::Worker, LineCheckMode::Install).await),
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
                &pool,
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
    let core = core_pool_for_test_url(database.url());
    let deadline = core.caller_work_deadline();

    let observed = check_line_at_first_operation(
        &core,
        fleet_lock_read(&core),
        RELEASE_LINE,
        LineRole::Other,
        LineCheckMode::NoInstall,
        deadline,
    )
    .await;
    let installing = check_line_at_first_operation(
        &core,
        fleet_lock_read(&core),
        RELEASE_LINE,
        LineRole::Worker,
        LineCheckMode::Install,
        deadline,
    )
    .await;
    core.close();

    assert_eq!(
        refusal_of(observed),
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::NoSchema,
            own_line: RELEASE_LINE,
        }
    );
    installing.expect("an install continues on a database with no line table");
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
            "CREATE TABLE horsies_migrations (version bigint PRIMARY KEY);
             INSERT INTO horsies_migrations VALUES (1000);",
        )
        .await
        .expect("a bookkeeping table of a chain before the release line");
    let core = core_pool_for_test_url(database.url());
    let deadline = core.caller_work_deadline();
    let mut refusals = Vec::new();
    for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
        refusals.push(refusal_of(
            check_line_at_first_operation(
                &core,
                fleet_lock_read(&core),
                RELEASE_LINE,
                LineRole::Worker,
                mode,
                deadline,
            )
            .await,
        ));
    }
    core.close();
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

/// The ledger read decides the reading of a database with no line table.
#[test]
fn the_reading_without_a_line_table_needs_its_one_row() {
    assert!(matches!(
        reading_without_line_table(&[]),
        Err(RowDecodeError::Shape { .. })
    ));
}

// ---------------------------------------------------------------------------
// The schema step of the broker, per schema mode
// ---------------------------------------------------------------------------

// `MigrateAndValidate` reads the line before the install lock and again
// under it, before any migration: see the release line tests of
// `broker::migrations::tests`, which run on a database at a chain prefix.

/// `ObserveOnly` (the core mode of `ASSUME_INITIALIZED` too): no schema
/// statement runs, but the first operation of each handle reads the line
/// once. A handle that the line admitted keeps its admission; a new handle
/// after the advance began is refused.
#[tokio::test]
async fn an_observing_broker_reads_the_line_once_at_its_first_operation() {
    let pool = migrated_pool().await;
    let admitted =
        PostgresBroker::from_test_url_observe_only(pool.url(), crate::ClientFamily::Rust);
    admitted
        .ensure_schema_initialized()
        .await
        .expect("a database at this build's line admits the handle");
    begin_advance_past_this_build(&pool).await;

    let later = PostgresBroker::from_test_url_observe_only(pool.url(), crate::ClientFamily::Rust);
    let refused = later
        .ensure_schema_initialized()
        .await
        .expect_err("the line refuses the new handle");

    assert!(
        matches!(
            refused,
            BrokerError::ReleaseLine(ReleaseLineRefusal::Superseded { own_line: own, .. }) if own == RELEASE_LINE
        ),
        "{refused:?}"
    );
    admitted
        .ensure_schema_initialized()
        .await
        .expect("the admitted handle reads the line once only");
}
