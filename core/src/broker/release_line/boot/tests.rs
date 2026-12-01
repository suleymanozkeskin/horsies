//! The release line check at the first operation: the decision table per
//! role and schema mode (pure), the check on a database, and the broker's
//! schema step in each schema mode.

use super::*;
use crate::broker::enqueue_history_tests::migrated_pool;
use crate::broker::error::BrokerError;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::release_line::RELEASE_LINE;
use crate::broker::{PostgresBroker, SchemaInitializationMode};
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
        own: line(OWN),
    })
}

fn newer(stored: LineStage) -> LineVerdict {
    LineVerdict::Refuse(ReleaseLineRefusal::Newer {
        stored,
        own: line(OWN),
    })
}

fn superseded(to: i32) -> LineVerdict {
    LineVerdict::Refuse(ReleaseLineRefusal::Superseded {
        own: line(OWN),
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
        for reading in [LineReading::NoLineTable, LineReading::NotSettled] {
            assert_eq!(
                line_verdict(reading, own, role, mode),
                LineVerdict::Current,
                "{role:?}, {reading:?}"
            );
        }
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
        assert_eq!(
            line_verdict(LineReading::NoLineTable, own, role, mode),
            not_yet(StoredLine::NoLineTable),
            "{role:?}"
        );
        assert_eq!(
            line_verdict(LineReading::NotSettled, own, role, mode),
            not_yet(StoredLine::Stage(LineStage::NotSettled)),
            "{role:?}"
        );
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
        own: line(2),
    }
    .to_string();
    assert!(
        newer.contains("release line 2") && newer.contains("release line 3"),
        "{newer}"
    );
    let not_yet = ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::NoLineTable,
        own: line(2),
    }
    .to_string();
    assert!(
        not_yet.contains("release line 2") && not_yet.contains("no release line"),
        "{not_yet}"
    );
    let superseded = ReleaseLineRefusal::Superseded {
        own: line(2),
        to: line(3),
    }
    .to_string();
    assert!(
        superseded.contains("release line 2") && superseded.contains("release line 3"),
        "{superseded}"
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
    let checked =
        check_line_at_first_operation(&core, own, role, mode, core.caller_work_deadline()).await;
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
            own: RELEASE_LINE,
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
                    own: RELEASE_LINE,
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
            own: next,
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
            own: RELEASE_LINE,
        }
    );
    assert_eq!(
        stored_line(&pool).await,
        ("SETTLED".to_owned(), next.as_sql(), None)
    );
}

/// A database with no schema has no line table: an install continues (it
/// creates the table and settles this build's line), and a process that
/// does not install is refused as not yet advanced.
#[tokio::test]
async fn a_database_with_no_line_table_admits_an_install_only() {
    let database = TestDatabase::create_empty().await;
    let core = core_pool_for_test_url(database.url());
    let deadline = core.caller_work_deadline();

    let observed = check_line_at_first_operation(
        &core,
        RELEASE_LINE,
        LineRole::Other,
        LineCheckMode::NoInstall,
        deadline,
    )
    .await;
    let installing = check_line_at_first_operation(
        &core,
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
            stored: StoredLine::NoLineTable,
            own: RELEASE_LINE,
        }
    );
    installing.expect("an install continues on a database with no line table");
}

// ---------------------------------------------------------------------------
// The schema step of the broker, per schema mode
// ---------------------------------------------------------------------------

/// `MigrateAndValidate`: the line is read before any migration; a database
/// that migrates away from this build's line refuses the install with
/// `ReleaseLine`, not retryable.
#[tokio::test]
async fn an_installing_broker_reads_the_line_before_any_migration() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    assert_eq!(
        broker.schema_initialization_mode(),
        SchemaInitializationMode::MigrateAndValidate
    );

    let refused = broker
        .ensure_schema_initialized()
        .await
        .expect_err("the line refuses the install");

    assert!(
        matches!(
            refused,
            BrokerError::ReleaseLine(ReleaseLineRefusal::Superseded { own, .. }) if own == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
}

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
            BrokerError::ReleaseLine(ReleaseLineRefusal::Superseded { own, .. }) if own == RELEASE_LINE
        ),
        "{refused:?}"
    );
    admitted
        .ensure_schema_initialized()
        .await
        .expect("the admitted handle reads the line once only");
}
