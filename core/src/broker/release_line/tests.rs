//! The release line: the build line, the decode of a stored line and stage,
//! the meaning of a missing function, the naming of a missing object, the
//! read of the stored line, and the refusal of an install by the line read
//! under the install lock.

use super::*;
use crate::broker::client_family::ClientFamily;
use crate::broker::core_rows::StatementLog;
use crate::broker::migrations::{
    install_schema_on, InstallLineRule, InstallLockPlan, SchemaInstallError,
};
use crate::broker::pools::core_pool_for_test_url;
use crate::db::CheckoutClass;
use crate::test_support::sql;
use crate::test_support::{
    begin_advance_past_this_build, migrated_pool, migrating_to_this_build_behind_the_fence,
};

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).unwrap()
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

#[test]
fn the_build_line_is_the_committed_file() {
    let committed = include_str!("../../../contract/release_line");
    assert_eq!(
        RELEASE_LINE.get().to_string(),
        committed.strip_suffix('\n').unwrap_or(committed)
    );
    assert_eq!(RELEASE_LINE.as_sql(), i32::from(RELEASE_LINE.get()));
}

#[test]
fn a_stored_line_is_1_to_65535() {
    assert_eq!(line(1).get(), 1);
    assert_eq!(line(65_535).get(), 65_535);
    for refused in [0, -1, 65_536, i32::MAX] {
        let error = ReleaseLine::from_stored(refused).expect_err("outside 1 to 65535");
        assert!(error.contains(&refused.to_string()), "{error}");
    }
}

#[test]
fn each_stored_stage_decodes_and_a_broken_one_is_refused() {
    assert_eq!(
        LineStage::decode("SETTLED", 2, None),
        Ok(LineStage::Settled { line: line(2) })
    );
    assert_eq!(
        LineStage::decode("ADVANCE_REQUESTED", 2, Some(3)),
        Ok(LineStage::AdvanceRequested {
            from: line(2),
            to: line(3),
        })
    );
    assert_eq!(
        LineStage::decode("MIGRATING", 2, Some(3)),
        Ok(LineStage::Migrating {
            from: line(2),
            to: line(3),
        })
    );
    for (state, settled, target) in [
        ("SETTLED", 2, Some(3)),
        ("ADVANCE_REQUESTED", 2, None),
        ("MIGRATING", 2, None),
        ("PAUSED", 2, None),
        ("SETTLED", 0, None),
        ("MIGRATING", 2, Some(70_000)),
    ] {
        assert!(
            LineStage::decode(state, settled, target).is_err(),
            "{state} {settled} {target:?}"
        );
    }
}

/// One case per arm of the verdict, for a build of line 2.
#[test]
fn a_missing_function_means_an_advance_only_past_the_build_line() {
    let own = line(2);
    let newer = |stage: LineStage| MissingFunctionVerdict::LineAdvanced {
        past: PastLine::Newer { stored: stage },
    };
    let cases = [
        (
            LineStage::Settled { line: line(3) },
            newer(LineStage::Settled { line: line(3) }),
        ),
        (
            LineStage::AdvanceRequested {
                from: line(3),
                to: line(4),
            },
            newer(LineStage::AdvanceRequested {
                from: line(3),
                to: line(4),
            }),
        ),
        (
            LineStage::Migrating {
                from: line(3),
                to: line(4),
            },
            newer(LineStage::Migrating {
                from: line(3),
                to: line(4),
            }),
        ),
        (
            LineStage::Migrating {
                from: line(2),
                to: line(3),
            },
            MissingFunctionVerdict::LineAdvanced {
                past: PastLine::Superseded { to_line: line(3) },
            },
        ),
        (
            LineStage::Settled { line: line(2) },
            MissingFunctionVerdict::NotAdvanced,
        ),
        (
            LineStage::Settled { line: line(1) },
            MissingFunctionVerdict::NotAdvanced,
        ),
        (
            LineStage::AdvanceRequested {
                from: line(2),
                to: line(3),
            },
            MissingFunctionVerdict::NotAdvanced,
        ),
        (
            LineStage::Migrating {
                from: line(1),
                to: line(2),
            },
            MissingFunctionVerdict::NotAdvanced,
        ),
    ];
    for (stage, verdict) in cases {
        assert_eq!(missing_function_verdict(stage, own), verdict, "{stage}");
    }
}

/// A refusal for a missing history leaf (`55H01`, a reader that names a
/// leaf whose relation is gone) does not name a missing object.
#[tokio::test]
async fn a_refusal_for_a_missing_history_leaf_names_no_missing_object() {
    let failure = StatementFailure::StatementRefused {
        statement: "send_task",
        cause: crate::db::RefusalCause::Server(Box::new(
            crate::test_support::raised_server_error("55H01", "history leaf missing").await,
        )),
    };
    assert!(!names_a_missing_object(&failure));
}

/// A failure that is not a server refusal never names a missing object.
#[test]
fn a_statement_that_was_not_sent_names_no_missing_object() {
    let failure = StatementFailure::NotSent {
        statement: "send_task",
        cause: crate::db::NotSentCause::TransactionAborted {
            failed_statement: "earlier",
        },
    };
    assert!(!names_a_missing_object(&failure));
}

// ---------------------------------------------------------------------------
// Database
// ---------------------------------------------------------------------------

/// The read of the stored line on a held connection answers the stored
/// stage: the settled line of the install, then the advance that migrates
/// away from it.
#[tokio::test]
async fn the_line_read_answers_the_stored_stage() {
    let pool = migrated_pool().await;
    let core = core_pool_for_test_url(pool.url());
    let read = || async {
        let mut connection = core
            .checkout(CheckoutClass::Batch)
            .await
            .expect("check out a connection");
        read_line_on(
            &mut connection,
            StatementLog::Off,
            core.caller_work_deadline(),
        )
        .await
        .expect("read the line")
    };
    assert_eq!(
        read().await,
        LineReading::Stored {
            stage: LineStage::Settled { line: RELEASE_LINE },
        }
    );

    begin_advance_past_this_build(&pool).await;

    assert_eq!(
        read().await,
        LineReading::Stored {
            stage: LineStage::Migrating {
                from: RELEASE_LINE,
                to: line(RELEASE_LINE.as_sql() + 1),
            },
        }
    );
    core.close();
}

/// An install whose read under the install lock finds the line migrating
/// from the line before this build's line to it is refused as not yet
/// advanced, with the migrating stage, and records no family. The family
/// row is removed first, so the install takes the install lock and reads the
/// line under it.
#[tokio::test]
async fn an_install_refused_under_the_install_lock_is_not_yet_advanced_and_writes_nothing() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    let _removed = sql::query("DELETE FROM horsies_client_family")
        .execute(&pool)
        .await
        .expect("remove the family row");
    let core = core_pool_for_test_url(pool.url());

    let refused = install_schema_on(
        &core,
        ClientFamily::Rust,
        InstallLineRule::FirstOperation(LineRole::Other),
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect_err("the read under the install lock refuses the install");
    core.close();

    let from = line(RELEASE_LINE.as_sql() - 1);
    assert!(
        matches!(
            &refused,
            SchemaInstallError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced {
                stored: StoredLine::Stage(LineStage::Migrating { from: stored_from, to }),
                own_line,
            }) if *stored_from == from && *to == RELEASE_LINE && *own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert!(refused.is_retryable());
    let families: i64 = sql::query_scalar("SELECT count(*) FROM horsies_client_family")
        .fetch_one(&pool)
        .await
        .expect("count the family rows");
    assert_eq!(families, 0);
}
