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
    // From a line below the build's line to a line past it: this build's
    // line is not the target, so no worker of it finishes the advance.
    let migrating_older_elsewhere = LineStage::Migrating {
        from: line(1),
        to: line(3),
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
                stored(migrating_older_elsewhere, holder),
                not_yet(stage(migrating_older_elsewhere)),
                not_yet(stage(migrating_older_elsewhere)),
            ),
            (
                stored(migrating_newer, holder),
                newer(migrating_newer),
                newer(migrating_newer),
            ),
        ]);
    }
    // The drain of the build's own line: only a worker stops, and only a
    // worker judges the request, with a live holder and with none.
    rows.extend([
        (
            stored(requested_own, AdvanceHolder::Live),
            LineVerdict::JudgeHeld { to: line(3) },
            LineVerdict::Current,
        ),
        (
            stored(requested_own, AdvanceHolder::Abandoned),
            LineVerdict::JudgeAbandoned { to: line(3) },
            LineVerdict::Current,
        ),
    ]);
    rows
}

/// An advance from a line below the build's line that migrates to the
/// build's line.
fn migrating_to_own() -> LineStage {
    LineStage::Migrating {
        from: line(1),
        to: line(OWN),
    }
}

/// An advance that migrates to the build's line: only an installing worker
/// finishes it, and only when no holder lives; every other process, and a
/// worker while a holder lives or when it does not install, is not yet
/// advanced.
#[test]
fn only_an_installing_worker_finishes_an_advance_to_its_line_that_has_no_holder() {
    let own = line(OWN);
    let refused = not_yet(StoredLine::Stage(migrating_to_own()));
    assert_eq!(
        line_verdict(
            stored(migrating_to_own(), AdvanceHolder::Abandoned),
            own,
            LineRole::Worker,
            LineCheckMode::Install,
        ),
        LineVerdict::FinishAdvance { from: line(1) }
    );
    for (holder, role, mode) in [
        (
            AdvanceHolder::Live,
            LineRole::Worker,
            LineCheckMode::Install,
        ),
        (
            AdvanceHolder::Abandoned,
            LineRole::Worker,
            LineCheckMode::NoInstall,
        ),
        (
            AdvanceHolder::Live,
            LineRole::Worker,
            LineCheckMode::NoInstall,
        ),
        (
            AdvanceHolder::Abandoned,
            LineRole::Other,
            LineCheckMode::Install,
        ),
        (AdvanceHolder::Live, LineRole::Other, LineCheckMode::Install),
        (
            AdvanceHolder::Abandoned,
            LineRole::Other,
            LineCheckMode::NoInstall,
        ),
    ] {
        assert_eq!(
            line_verdict(stored(migrating_to_own(), holder), own, role, mode),
            refused,
            "{holder:?} {role:?} {mode:?}"
        );
    }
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

/// Each answer of the worker's withdraw after the grace is its answer
/// with the times that it carries; another text, or times against the
/// answer, are refused.
#[test]
fn each_abandoned_answer_needs_its_times_and_an_unknown_one_is_refused() {
    let seen = chrono::Utc::now();
    let judged = seen + chrono::Duration::seconds(5);
    for (text, answer) in [
        ("WITHDRAWN", AbandonedAnswer::Withdrawn),
        ("HOLDER_LIVE", AbandonedAnswer::HolderLive),
        ("MIGRATION_STARTED", AbandonedAnswer::MigrationStarted),
        ("NOT_REQUESTED", AbandonedAnswer::NotRequested),
    ] {
        assert_eq!(AbandonedAnswer::decode(text, None, None), Ok(answer));
        assert!(AbandonedAnswer::decode(text, Some(seen), Some(judged)).is_err());
    }
    assert_eq!(
        AbandonedAnswer::decode("FIRST_SEEN_ABANDONED", Some(seen), Some(seen)),
        Ok(AbandonedAnswer::FirstSeenAbandoned { seen_at: seen })
    );
    assert_eq!(
        AbandonedAnswer::decode("WITHIN_GRACE", Some(seen), Some(judged)),
        Ok(AbandonedAnswer::WithinGrace {
            seen_at: seen,
            judged_at: judged,
        })
    );
    assert!(AbandonedAnswer::decode("WITHIN_GRACE", None, None).is_err());
    assert!(AbandonedAnswer::decode("FIRST_SEEN_ABANDONED", Some(seen), None).is_err());
    let unknown =
        AbandonedAnswer::decode("WITHDRAWN_TWICE", None, None).expect_err("an unknown answer");
    assert!(unknown.contains("\"WITHDRAWN_TWICE\""), "{unknown}");
}

/// The abandonment grace is 10 minutes, and its milliseconds are the
/// argument of the SQL function.
#[test]
fn the_abandonment_grace_is_ten_minutes() {
    assert_eq!(
        ADVANCE_ABANDONMENT_GRACE,
        std::time::Duration::from_secs(600)
    );
    assert_eq!(ADVANCE_ABANDONMENT_GRACE_MS, 600_000);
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
/// each judgement from its script, in order, and counts the reads. A call
/// past the script is a defect of the test.
struct ScriptedPort {
    reads: std::sync::Mutex<std::collections::VecDeque<LineReading>>,
    locked_reads: std::sync::Mutex<std::collections::VecDeque<LineReading>>,
    judgements: std::sync::Mutex<std::collections::VecDeque<AbandonedAnswer>>,
    failure_records:
        std::sync::Mutex<std::collections::VecDeque<Result<MigrationFailureRecord, LineReadError>>>,
    reads_made: std::sync::atomic::AtomicU32,
    locked_reads_made: std::sync::atomic::AtomicU32,
    record_reads_made: std::sync::atomic::AtomicU32,
}

impl ScriptedPort {
    fn new(reads: Vec<LineReading>, judgements: Vec<AbandonedAnswer>) -> Self {
        Self::with_locked_reads(reads, Vec::new(), judgements)
    }

    fn with_locked_reads(
        reads: Vec<LineReading>,
        locked_reads: Vec<LineReading>,
        judgements: Vec<AbandonedAnswer>,
    ) -> Self {
        Self {
            reads: std::sync::Mutex::new(reads.into()),
            locked_reads: std::sync::Mutex::new(locked_reads.into()),
            judgements: std::sync::Mutex::new(judgements.into()),
            failure_records: std::sync::Mutex::new(std::collections::VecDeque::new()),
            reads_made: std::sync::atomic::AtomicU32::new(0),
            locked_reads_made: std::sync::atomic::AtomicU32::new(0),
            record_reads_made: std::sync::atomic::AtomicU32::new(0),
        }
    }

    /// The port that reads `reads` and then the failure record `record`.
    fn with_failure_record(
        reads: Vec<LineReading>,
        record: Result<MigrationFailureRecord, LineReadError>,
    ) -> Self {
        let port = Self::new(reads, Vec::new());
        port.failure_records
            .lock()
            .expect("the script lock")
            .push_back(record);
        port
    }

    fn record_reads_made(&self) -> u32 {
        self.record_reads_made
            .load(std::sync::atomic::Ordering::SeqCst)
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

    async fn withdraw_abandoned(&self, to: ReleaseLine) -> Result<AbandonedAnswer, LineCheckError> {
        assert_eq!(to, line(3), "the judgement names the target of the request");
        let next = self.judgements.lock().expect("the script lock").pop_front();
        Ok(next.expect("the check judged past its script"))
    }

    async fn read_migration_failure(&self) -> Result<MigrationFailureRecord, LineReadError> {
        let _counted = self
            .record_reads_made
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let next = self
            .failure_records
            .lock()
            .expect("the script lock")
            .pop_front();
        next.expect("the check read the failure record past its script")
    }
}

/// A recorded refusal of migration 1031 with SQLSTATE 23505.
fn recorded_failure(failed_at: DateTime<Utc>) -> MigrationFailureRecord {
    MigrationFailureRecord::Recorded {
        failed_at,
        failure: MigrationFailure::of_stored(
            1031,
            SqlStateCode::parse("23505").expect("a SQLSTATE"),
            "a test refusal".to_owned(),
        ),
    }
}

/// A check that the line refuses as not yet advanced while the advance to
/// the build line migrates reads the failure record once; a recorded
/// failure is the refusal `MigrationFailed`, with the lines of the advance,
/// the build line and the record. It holds for a process that is not a
/// worker and for a worker while another process holds the advance.
#[tokio::test]
async fn a_migrating_line_with_a_recorded_failure_refuses_with_the_failure() {
    let failed_at = chrono::DateTime::parse_from_rfc3339("2026-12-02T08:30:00Z")
        .expect("a time")
        .with_timezone(&Utc);
    for (role, holder) in [
        (LineRole::Other, AdvanceHolder::Abandoned),
        (LineRole::Other, AdvanceHolder::Live),
        (LineRole::Worker, AdvanceHolder::Live),
    ] {
        let port = ScriptedPort::with_failure_record(
            vec![stored(migrating_to_own(), holder)],
            Ok(recorded_failure(failed_at)),
        );

        let checked = run_line_check(&port, line(OWN), role, LineCheckMode::Install).await;

        match checked {
            Err(LineCheckError::MigrationFailed(failed)) => assert_eq!(
                *failed,
                ReleaseLineMigrationFailed {
                    from: line(1),
                    to: line(OWN),
                    own_line: line(OWN),
                    version: 1031,
                    sqlstate: SqlStateCode::parse("23505").expect("a SQLSTATE"),
                    failure: "a test refusal".to_owned(),
                    failed_at,
                },
                "{role:?} {holder:?}"
            ),
            other => panic!("expected MigrationFailed for {role:?} {holder:?}, got {other:?}"),
        }
        assert_eq!(port.record_reads_made(), 1, "{role:?} {holder:?}");
    }
}

/// A migrating line with no recorded failure keeps the refusal as not yet
/// advanced, after one read of the record.
#[tokio::test]
async fn a_migrating_line_with_no_recorded_failure_stays_not_yet_advanced() {
    let port = ScriptedPort::with_failure_record(
        vec![stored(migrating_to_own(), AdvanceHolder::Live)],
        Ok(MigrationFailureRecord::NotRecorded),
    );

    let checked = run_line_check(&port, line(OWN), LineRole::Other, LineCheckMode::Install).await;

    assert_eq!(
        refusal_of(checked),
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::Stage(migrating_to_own()),
            own_line: line(OWN),
        }
    );
    assert_eq!(port.record_reads_made(), 1);
}

/// A read of the failure record that fails keeps the refusal as not yet
/// advanced: the refusal is true either way, and the check does not fail
/// for the read.
#[tokio::test]
async fn a_failed_read_of_the_failure_record_keeps_the_refusal() {
    let port = ScriptedPort::with_failure_record(
        vec![stored(migrating_to_own(), AdvanceHolder::Live)],
        Err(LineReadError::Statement(
            crate::db::StatementFailure::NotSent {
                statement: "horsies_release_line_records",
                cause: crate::db::NotSentCause::ConnectionClosed,
            },
        )),
    );

    let checked = run_line_check(&port, line(OWN), LineRole::Other, LineCheckMode::Install).await;

    assert_eq!(
        refusal_of(checked),
        ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::Stage(migrating_to_own()),
            own_line: line(OWN),
        }
    );
    assert_eq!(port.record_reads_made(), 1);
}

/// A refusal whose stored line does not migrate (an older settled line, a
/// newer line, an advance from the build line that migrates) reads no
/// failure record.
#[tokio::test]
async fn a_refusal_of_a_line_that_does_not_migrate_to_it_reads_no_record() {
    let cases = [
        (
            LineStage::Settled { line: line(1) },
            ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::Stage(LineStage::Settled { line: line(1) }),
                own_line: line(OWN),
            },
        ),
        (
            LineStage::Settled { line: line(3) },
            ReleaseLineRefusal::Newer {
                stored: LineStage::Settled { line: line(3) },
                own_line: line(OWN),
            },
        ),
        (
            LineStage::Migrating {
                from: line(OWN),
                to: line(3),
            },
            ReleaseLineRefusal::Superseded {
                own_line: line(OWN),
                to: line(3),
            },
        ),
    ];
    for (stage, refusal) in cases {
        let port = ScriptedPort::new(vec![stored(stage, AdvanceHolder::Live)], Vec::new());

        let checked =
            run_line_check(&port, line(OWN), LineRole::Other, LineCheckMode::Install).await;

        assert_eq!(refusal_of(checked), refusal, "{stage:?}");
        assert_eq!(port.record_reads_made(), 0, "{stage:?}");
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

/// A request from the build line to line 3 that a live holder holds.
fn held_request() -> LineReading {
    stored(
        LineStage::AdvanceRequested {
            from: line(OWN),
            to: line(3),
        },
        AdvanceHolder::Live,
    )
}

/// The worker check of line 2 over `port`.
async fn worker_check(port: &ScriptedPort) -> Result<LineAdmission, LineCheckError> {
    run_line_check(port, line(OWN), LineRole::Worker, LineCheckMode::Install).await
}

/// A judgement that found no request (another worker withdrew first) reads
/// again, and the settled line of the second read admits the worker.
#[tokio::test]
async fn a_judgement_that_found_no_request_reads_again_and_a_settled_line_admits() {
    let port = ScriptedPort::new(
        vec![
            abandoned_request(),
            stored(
                LineStage::Settled { line: line(OWN) },
                AdvanceHolder::Abandoned,
            ),
        ],
        vec![AbandonedAnswer::NotRequested],
    );

    assert_eq!(
        worker_check(&port).await.expect("the second read admits"),
        LineAdmission::Current
    );
    assert_eq!(port.reads_made(), 2);
}

/// Each of the two reads finds an abandoned request that its judgement then
/// does not find: the check ends with `Changed` after two reads, and a
/// later start reads again.
#[tokio::test]
async fn two_judgements_that_found_no_request_end_the_check_as_changed() {
    let port = ScriptedPort::new(
        vec![abandoned_request(), abandoned_request()],
        vec![AbandonedAnswer::NotRequested, AbandonedAnswer::NotRequested],
    );

    let checked = worker_check(&port).await;

    assert!(
        matches!(checked, Err(LineCheckError::Changed)),
        "{checked:?}"
    );
    assert_eq!(port.reads_made(), LINE_CHECK_READS);
    assert_eq!(LINE_CHECK_READS, 2);
}

/// A holder that took the advance, migrations that started, the first read
/// with no holder, and a request within the grace: the worker is
/// superseded and reads no more; its supervisor restarts it with backoff.
#[tokio::test]
async fn a_request_held_or_within_the_grace_supersedes_the_worker() {
    let seen = chrono::Utc::now();
    for answer in [
        AbandonedAnswer::HolderLive,
        AbandonedAnswer::MigrationStarted,
        AbandonedAnswer::FirstSeenAbandoned { seen_at: seen },
        AbandonedAnswer::WithinGrace {
            seen_at: seen,
            judged_at: seen + chrono::Duration::seconds(30),
        },
    ] {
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

/// A read that finds a live holder is judged too, so the judgement clears
/// the abandonment record: `HOLDER_LIVE` supersedes the worker after one
/// read and one judgement; a holder that ended before the judgement is
/// judged as abandoned (here withdrawn after the grace: the worker starts).
#[tokio::test]
async fn a_read_with_a_live_holder_is_judged_and_the_judgement_decides() {
    let held = ScriptedPort::new(vec![held_request()], vec![AbandonedAnswer::HolderLive]);

    assert_eq!(
        refusal_of(worker_check(&held).await),
        ReleaseLineRefusal::Superseded {
            own_line: line(OWN),
            to: line(3),
        }
    );
    assert_eq!(held.reads_made(), 1);
    assert_eq!(
        held.locked_reads_made(),
        0,
        "a held request is a stored stage: it decides before the install lock"
    );
    assert!(
        held.judgements.lock().expect("the script lock").is_empty(),
        "the held request is judged once"
    );

    let ended = ScriptedPort::new(vec![held_request()], vec![AbandonedAnswer::Withdrawn]);

    assert_eq!(
        worker_check(&ended).await.expect("the withdraw admits"),
        LineAdmission::Current
    );
    assert_eq!(ended.reads_made(), 1);
}

/// A request withdrawn after the grace admits the worker after one read.
#[tokio::test]
async fn a_request_withdrawn_after_the_grace_admits_the_worker() {
    let port = ScriptedPort::new(vec![abandoned_request()], vec![AbandonedAnswer::Withdrawn]);

    assert_eq!(
        worker_check(&port).await.expect("the withdraw admits"),
        LineAdmission::Current
    );
    assert_eq!(port.reads_made(), 1);
}

/// An advance to the worker's line with no holder: the installing worker
/// is admitted to finish it, with no judgement.
#[tokio::test]
async fn an_advance_to_the_worker_line_with_no_holder_admits_the_finish() {
    let port = ScriptedPort::new(
        vec![stored(migrating_to_own(), AdvanceHolder::Abandoned)],
        vec![],
    );

    assert_eq!(
        worker_check(&port)
            .await
            .expect("the check admits the finish"),
        LineAdmission::FinishAdvance { from: line(1) }
    );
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
            Ok(LineAdmission::Current),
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
            Ok(LineAdmission::Current),
            1,
        ),
        (
            LineCheckMode::NoInstall,
            LineReading::NotSettled,
            vec![settled_own],
            Ok(LineAdmission::Current),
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
            Ok(LineAdmission::Current),
            0,
        ),
        (
            LineCheckMode::NoInstall,
            settled_own,
            Vec::new(),
            Ok(LineAdmission::Current),
            0,
        ),
    ];
    for (mode, first, under_lock, expected, locked_reads) in cases {
        for role in [LineRole::Worker, LineRole::Other] {
            let port = ScriptedPort::with_locked_reads(vec![first], under_lock.clone(), Vec::new());

            let checked = run_line_check(&port, own, role, mode).await;

            let outcome = match checked {
                Ok(admission) => Ok(admission),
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
        line_verdict_under_install_lock(
            stored(migrating_to_own(), AdvanceHolder::Abandoned),
            own,
            LineRole::Worker,
        ),
        LockedLineVerdict::Changed
    );
    assert_eq!(
        line_verdict_under_install_lock(abandoned_request(), own, LineRole::Other),
        LockedLineVerdict::Continue
    );
    assert_eq!(
        line_verdict_under_install_lock(held_request(), own, LineRole::Worker),
        LockedLineVerdict::Refuse(ReleaseLineRefusal::Superseded {
            own_line: own,
            to: line(3),
        })
    );
    assert_eq!(
        line_verdict_under_install_lock(held_request(), own, LineRole::Other),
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
) -> Result<LineAdmission, LineCheckError> {
    let core = core_pool_for_test_url(pool.url());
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

fn refusal_of(checked: Result<LineAdmission, LineCheckError>) -> ReleaseLineRefusal {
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

/// The abandonment record of the stored line: `holder_free_seen_at`.
async fn holder_free_seen_at(pool: &sql::TestPool) -> Option<chrono::DateTime<chrono::Utc>> {
    sql::query_scalar("SELECT holder_free_seen_at FROM horsies_release_line_records()")
        .fetch_one(pool)
        .await
        .expect("read the abandonment record")
}

/// Moves the abandonment record of the stored line `past` the grace into
/// the past, as if the first read with no holder had been that long ago.
async fn age_the_abandonment_record(pool: &sql::TestPool, past: std::time::Duration) {
    let _aged = sql::query(
        "UPDATE horsies_release_line \
         SET holder_free_seen_at = holder_free_seen_at - $1::bigint * interval '1 millisecond'",
    )
    .bind(i64::try_from(past.as_millis()).expect("a test span in milliseconds"))
    .execute(pool)
    .await
    .expect("age the abandonment record");
}

/// A worker that meets a request of its own line with no holder records
/// the first read with no holder and is refused as superseded; a later
/// check within the grace is refused again and keeps the first time; once
/// the grace passed from that time, the check withdraws the request and
/// the worker continues: the database is settled at its line again.
#[tokio::test]
async fn a_worker_withdraws_a_request_with_no_holder_only_after_the_abandonment_grace() {
    let pool = migrated_pool().await;
    let to = request_advance_past_this_build(&pool).await;
    let superseded = ReleaseLineRefusal::Superseded {
        own_line: RELEASE_LINE,
        to,
    };
    let worker = || {
        check(
            &pool,
            RELEASE_LINE,
            LineRole::Worker,
            LineCheckMode::Install,
        )
    };

    assert_eq!(refusal_of(worker().await), superseded);
    let first = holder_free_seen_at(&pool)
        .await
        .expect("the first read with no holder is recorded");
    assert_eq!(refusal_of(worker().await), superseded);
    assert_eq!(holder_free_seen_at(&pool).await, Some(first));
    assert_eq!(
        stored_line(&pool).await,
        (
            "ADVANCE_REQUESTED".to_owned(),
            RELEASE_LINE.as_sql(),
            Some(to.as_sql())
        )
    );

    age_the_abandonment_record(&pool, ADVANCE_ABANDONMENT_GRACE).await;
    assert_eq!(
        worker()
            .await
            .expect("the worker continues after the withdraw"),
        LineAdmission::Current
    );
    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql(), None)
    );
    assert_eq!(holder_free_seen_at(&pool).await, None);
}

/// A holder that comes back clears the abandonment record: the grace
/// counts again from the next read with no holder, so a span with a live
/// holder never counts toward it. Both a run of the command that holds the
/// request again (the request answers `ALREADY_REQUESTED`) and a check that
/// finds a live holder clear it.
#[tokio::test]
async fn a_holder_that_comes_back_clears_the_abandonment_record() {
    let pool = migrated_pool().await;
    let to = request_advance_past_this_build(&pool).await;
    let worker = || {
        check(
            &pool,
            RELEASE_LINE,
            LineRole::Worker,
            LineCheckMode::Install,
        )
    };

    let _first = refusal_of(worker().await);
    assert!(holder_free_seen_at(&pool).await.is_some());
    let again: String = sql::query_scalar(
        "SELECT outcome FROM horsies_request_line_advance($1, $2, 'release line test')",
    )
    .bind(RELEASE_LINE.as_sql())
    .bind(to.as_sql())
    .fetch_one(&pool)
    .await
    .expect("request the advance again");
    assert_eq!(again, "ALREADY_REQUESTED");
    assert_eq!(holder_free_seen_at(&pool).await, None);

    let _second = refusal_of(worker().await);
    assert!(holder_free_seen_at(&pool).await.is_some());
    let holder = hold_the_advance(pool.url()).await;
    let _held = refusal_of(worker().await);
    assert_eq!(holder_free_seen_at(&pool).await, None);
    drop(holder);
}

/// An advance from the line before this build's line that migrates to this
/// line with no holder (`horsies upgrade` died after `MIGRATING`, and every
/// migration of the chain is applied): an installing worker of this line
/// finishes it with the settle alone and starts.
#[tokio::test]
async fn a_worker_finishes_an_abandoned_advance_to_its_line_with_the_settle_alone() {
    let pool = migrated_pool().await;
    migrating_to_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    broker
        .ensure_schema_initialized_as(LineRole::Worker)
        .await
        .expect("the worker finishes the advance and starts");

    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql(), None)
    );
}

/// Record a refused migration 1024 (SQLSTATE 23505) of the advance to this
/// build's line that `pool` migrates.
async fn record_refused_migration(pool: &sql::TestPool) {
    let recorded: String = sql::query_scalar(
        "SELECT horsies_record_line_migration_failure($1, 1024, '23505', 'a test refusal')",
    )
    .bind(RELEASE_LINE.as_sql())
    .fetch_one(pool)
    .await
    .expect("record a refused migration");
    assert_eq!(recorded, "RECORDED");
}

/// Assert that `refused` is the refusal of the failure that
/// [`record_refused_migration`] recorded, with the lines of the advance,
/// and that it is not retryable.
fn assert_the_recorded_failure(refused: &BrokerError) {
    let from = line(RELEASE_LINE.as_sql() - 1);
    assert!(
        matches!(
            refused,
            BrokerError::ReleaseLineMigrationFailed(failed)
                if failed.from == from
                    && failed.to == RELEASE_LINE
                    && failed.own_line == RELEASE_LINE
                    && failed.version == 1024
                    && failed.sqlstate.as_str() == "23505"
                    && failed.failure == "a test refusal"
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable(), "{refused}");
}

/// A recorded refused advance migration stops the finish: an installing
/// worker of the target line is refused with the recorded failure (the
/// migration, its SQLSTATE and its text), and the stored line stays as it
/// was.
#[tokio::test]
async fn a_recorded_refused_migration_refuses_the_worker_and_writes_nothing() {
    let pool = migrated_pool().await;
    migrating_to_this_build(&pool).await;
    record_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = broker
        .ensure_schema_initialized_as(LineRole::Worker)
        .await
        .expect_err("the recorded failure refuses the worker");

    assert_the_recorded_failure(&refused);
    assert_eq!(
        stored_line(&pool).await,
        (
            "MIGRATING".to_owned(),
            RELEASE_LINE.as_sql() - 1,
            Some(RELEASE_LINE.as_sql())
        )
    );
}

/// While a running advance holds the holder lock, an installing worker of
/// the target line does not finish it: it is refused as not yet advanced.
#[tokio::test]
async fn a_worker_does_not_finish_an_advance_that_a_holder_runs() {
    let pool = migrated_pool().await;
    migrating_to_this_build(&pool).await;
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

    assert!(
        matches!(refusal, ReleaseLineRefusal::NotYetAdvanced { .. }),
        "{refusal:?}"
    );
    assert_eq!(stored_line(&pool).await.0, "MIGRATING");
}

/// A producer that installs while the advance to its line migrates with a
/// recorded refused migration is refused with the recorded failure, not as
/// not yet advanced, and writes nothing.
#[tokio::test]
async fn a_recorded_refused_migration_refuses_a_producer_with_the_failure() {
    let pool = migrated_pool().await;
    migrating_to_this_build(&pool).await;
    record_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = broker
        .ensure_schema_initialized()
        .await
        .expect_err("the recorded failure refuses the producer");

    assert_the_recorded_failure(&refused);
    assert_eq!(stored_line(&pool).await.0, "MIGRATING");
}

/// A producer that installs never finishes an advance: it is refused as not
/// yet advanced and writes nothing.
#[tokio::test]
async fn a_producer_never_finishes_an_advance() {
    let pool = migrated_pool().await;
    migrating_to_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = broker
        .ensure_schema_initialized()
        .await
        .expect_err("the producer is refused");

    assert!(
        matches!(
            refused,
            BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced { .. })
        ),
        "{refused:?}"
    );
    assert_eq!(stored_line(&pool).await.0, "MIGRATING");
}

/// Two workers of this build's line start while the advance to it migrates
/// with no holder; both checks admit the finish. Worker A finishes it.
/// Worker B then takes the holder lock and reads the line settled: its own
/// plain install runs after the finish all the same, so a worker of another
/// client family is refused by the family check, and a worker of the
/// database's family starts.
#[tokio::test]
async fn a_second_worker_that_finds_the_advance_settled_runs_its_own_install() {
    let pool = migrated_pool().await;
    migrating_to_this_build(&pool).await;
    let from = ReleaseLine::from_stored(RELEASE_LINE.as_sql() - 1).expect("the line before");
    let first = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    first
        .install_after_admission(LineRole::Worker, LineAdmission::FinishAdvance { from })
        .await
        .expect("worker A finishes the advance");
    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql(), None)
    );

    let other_family = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Python);
    let refused = other_family
        .install_after_admission(LineRole::Worker, LineAdmission::FinishAdvance { from })
        .await
        .expect_err("the install after the finish checks the client family");
    assert!(
        matches!(refused, BrokerError::ClientFamilyMismatch { .. }),
        "{refused:?}"
    );
    let same_family = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    same_family
        .install_after_admission(LineRole::Worker, LineAdmission::FinishAdvance { from })
        .await
        .expect("worker B of the database's family starts");
}

/// The longest wait of a test for the server to end a dropped session and
/// free its advisory lock.
const SESSION_END_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
/// The pause between two reads of that wait.
const SESSION_END_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// Wait until no session holds the advance holder lock of `pool`.
///
/// # Panics
///
/// Past [`SESSION_END_WAIT`]: the test cannot go on.
async fn wait_until_no_advance_holder(pool: &sql::TestPool) {
    let until = tokio::time::Instant::now() + SESSION_END_WAIT;
    loop {
        let holder: String =
            sql::query_scalar("SELECT advance_holder FROM horsies_release_line_state()")
                .fetch_one(pool)
                .await
                .expect("read the advance holder");
        match (holder.as_str(), tokio::time::Instant::now() < until) {
            ("ABANDONED", _) => return,
            (_, true) => tokio::time::sleep(SESSION_END_POLL).await,
            (_, false) => {
                panic!("the advance holder lock is still held after {SESSION_END_WAIT:?}")
            }
        }
    }
}

/// `horsies upgrade --withdraw` on a database: a live holder refuses it
/// with `ADVANCE_IN_PROGRESS` and nothing changes; the run keeps no lock, so
/// a new holder takes the advance holder lock after it; with no holder it
/// withdraws the request, and a second run finds no request.
#[tokio::test]
async fn the_withdraw_command_refuses_a_held_request_and_withdraws_an_abandoned_one() {
    let pool = migrated_pool().await;
    let to = request_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let holder = hold_the_advance(pool.url()).await;

    let held = broker.withdraw_advance().await;

    assert!(
        matches!(
            held,
            Err(crate::broker::release_line::WithdrawError::AdvanceInProgress { .. })
        ),
        "{held:?}"
    );
    assert_eq!(
        stored_line(&pool).await,
        (
            "ADVANCE_REQUESTED".to_owned(),
            RELEASE_LINE.as_sql(),
            Some(to.as_sql())
        )
    );
    drop(holder);
    wait_until_no_advance_holder(&pool).await;
    let retaken = hold_the_advance(pool.url()).await;
    drop(retaken);
    wait_until_no_advance_holder(&pool).await;

    let withdrawn = broker
        .withdraw_advance()
        .await
        .expect("no holder: the request is withdrawn");

    assert_eq!(
        withdrawn,
        crate::broker::release_line::AdvanceWithdrawn {
            from: RELEASE_LINE,
            to,
        }
    );
    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), RELEASE_LINE.as_sql(), None)
    );
    let again = broker.withdraw_advance().await;
    assert!(
        matches!(
            again,
            Err(crate::broker::release_line::WithdrawError::NotRequested { .. })
        ),
        "{again:?}"
    );
}

/// The database of `pool` (settled at this build's line, every migration
/// applied) as an advance from the line before it to this line that
/// migrates with no holder: the state that `horsies upgrade` leaves when it
/// dies after `MIGRATING` and after the last migration committed.
async fn migrating_to_this_build(pool: &sql::TestPool) {
    let _moved = sql::query(
        "UPDATE horsies_release_line \
         SET state = 'MIGRATING', settled_line = $1 - 1, target_line = $1, \
             requested_at = now(), requested_by = 'release line test', migrating_at = now()",
    )
    .bind(RELEASE_LINE.as_sql())
    .execute(pool)
    .await
    .expect("move the stored line to MIGRATING to this build's line");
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

    let observed = check_line_at_first_operation(
        &core,
        RELEASE_LINE,
        LineRole::Other,
        LineCheckMode::NoInstall,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await;
    let installing = check_line_at_first_operation(
        &core,
        RELEASE_LINE,
        LineRole::Worker,
        LineCheckMode::Install,
        InstallLockPlan::fleet(),
        StatementLog::Off,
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
            "CREATE TABLE horsies_migrations \
             (version bigint PRIMARY KEY, success boolean NOT NULL);
             INSERT INTO horsies_migrations VALUES (1000, true);",
        )
        .await
        .expect("a bookkeeping table of a chain before the release line");
    let core = core_pool_for_test_url(database.url());
    let mut refusals = Vec::new();
    for mode in [LineCheckMode::Install, LineCheckMode::NoInstall] {
        refusals.push(refusal_of(
            check_line_at_first_operation(
                &core,
                RELEASE_LINE,
                LineRole::Worker,
                mode,
                InstallLockPlan::fleet(),
                StatementLog::Off,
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
        ledger_presence_of_rows(&[]),
        Err(RowDecodeError::Shape { .. })
    ));
    assert!(matches!(
        reading_before_line_of_rows(&[]),
        Err(RowDecodeError::Shape { .. })
    ));
}

/// A database with no line table and no bookkeeping table needs no other
/// read; with the bookkeeping table, its newest migration decides.
#[test]
fn a_database_with_no_line_table_reads_its_newest_migration_only_with_a_bookkeeping_table() {
    assert_eq!(without_line_table(false), WithoutLineTable::NoSchema);
    assert_eq!(
        without_line_table(true),
        WithoutLineTable::ReadNewestMigration
    );
}

/// The newest migration recorded as succeeded of a schema with no line
/// table: 1010 and 1011, which no release before the release line applies,
/// are a stopped first upgrade; the newest migration of each release
/// (1000, 1006, 1009), every other migration before 1012, a version this
/// build does not ship (65, a horsies-rust 0.x ledger), a version at or
/// after 1012, and no succeeded row are a schema before the release line.
#[test]
fn only_the_migrations_that_no_release_applies_read_as_a_stopped_first_upgrade() {
    for newest in [1010, 1011] {
        assert_eq!(
            reading_before_line(Some(newest)),
            LineReading::FirstUpgradeStopped { newest },
            "{newest}"
        );
    }
    for newest in [
        65, 1000, 1001, 1005, 1006, 1007, 1008, 1009, 1012, 1013, 9999,
    ] {
        assert_eq!(
            reading_before_line(Some(newest)),
            LineReading::SchemaBeforeLine,
            "{newest}"
        );
    }
    assert_eq!(reading_before_line(None), LineReading::SchemaBeforeLine);
}

/// A stopped first upgrade admits a process that installs, in either role:
/// its install completes the chain. A process that does not install is
/// refused as on a schema before the release line, and its refusal names
/// that stored state.
#[test]
fn a_stopped_first_upgrade_admits_an_install_and_refuses_every_other_process() {
    let own = line(OWN);
    let stopped = LineReading::FirstUpgradeStopped { newest: 1010 };
    assert_eq!(stopped.stored_line(), StoredLine::SchemaBeforeLine);
    for role in [LineRole::Worker, LineRole::Other] {
        assert_eq!(
            line_verdict(stopped, own, role, LineCheckMode::Install),
            LineVerdict::Current,
            "{role:?}"
        );
        assert_eq!(
            line_verdict(stopped, own, role, LineCheckMode::NoInstall),
            not_yet(StoredLine::SchemaBeforeLine),
            "{role:?}"
        );
        assert_eq!(
            reading_before_lock(stopped, own, role, LineCheckMode::Install),
            ReadingBeforeLock::Decides,
            "{role:?}"
        );
        assert_eq!(
            reading_before_lock(stopped, own, role, LineCheckMode::NoInstall),
            ReadingBeforeLock::ReadAgainUnderLock,
            "{role:?}"
        );
        assert_eq!(
            line_verdict_under_install_lock(stopped, own, role),
            LockedLineVerdict::Continue,
            "{role:?}"
        );
    }
    assert_eq!(
        producer_line_verdict(stopped, own, LineCheckMode::NoInstall),
        ProducerLineVerdict::Refuse(ReleaseLineRefusal::NotYetAdvanced {
            stored: StoredLine::SchemaBeforeLine,
            own_line: own,
        })
    );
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
