use chrono::Utc;
use uuid::Uuid;

use super::*;
use crate::broker::enqueue_history_tests::migrated_pool;
use crate::broker::{CancelTaskError, PostgresBroker, SendKind};
use crate::core::config::retention::EnqueueRetention;
use crate::test_support::sql::{self, TestPool};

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
    let cases = [
        (
            LineStage::Settled { line: line(3) },
            MissingFunctionVerdict::LineAdvanced { stored: line(3) },
        ),
        (
            LineStage::AdvanceRequested {
                from: line(3),
                to: line(4),
            },
            MissingFunctionVerdict::LineAdvanced { stored: line(3) },
        ),
        (
            LineStage::Migrating {
                from: line(3),
                to: line(4),
            },
            MissingFunctionVerdict::LineAdvanced { stored: line(3) },
        ),
        (
            LineStage::Migrating {
                from: line(2),
                to: line(3),
            },
            MissingFunctionVerdict::LineAdvanced { stored: line(3) },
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

// ---------------------------------------------------------------------------
// Database: the fence answers of a send, and the 42883 mapping
// ---------------------------------------------------------------------------

/// One unkeyed send of a new task by this build.
async fn send(broker: &PostgresBroker) -> Result<Uuid, BrokerError> {
    broker
        .enqueue(
            "release_line.send",
            "{}",
            "default",
            50,
            Some(Utc::now()),
            None,
            None,
            None,
            Some(crate::core::history::identity::uuid7::mint_task_id().unwrap()),
            None,
            None,
            EnqueueRetention::Default,
            Some(false),
            SendKind::First,
        )
        .await
}

/// Runs `statement` and returns its one text.
async fn text_of(pool: &TestPool, statement: &str) -> String {
    sql::query_scalar(statement)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"))
}

/// Moves the database of `pool` from this build's line to the next line,
/// through `MIGRATING`.
async fn begin_advance_past_this_build(pool: &TestPool) {
    let own = RELEASE_LINE.as_sql();
    let next = own + 1;
    assert_eq!(
        text_of(
            pool,
            &format!(
                "SELECT outcome FROM horsies_request_line_advance({own}, {next}, 'release line test')"
            ),
        )
        .await,
        "REQUESTED"
    );
    assert_eq!(
        text_of(
            pool,
            &format!("SELECT horsies_begin_line_migration({next})")
        )
        .await,
        "MIGRATING"
    );
}

/// The SQLSTATE of a refused statement, or `None` for another failure.
fn refused_code(error: &BrokerError) -> Option<String> {
    match error {
        BrokerError::Statement(StatementFailure::StatementRefused { cause, .. }) => {
            Some(cause.server_error().code().code().to_owned())
        }
        _ => None,
    }
}

#[tokio::test]
async fn a_send_while_the_advance_migrates_away_from_this_line_is_hr001_and_writes_nothing() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    assert_eq!(
        refused_code(&refused).as_deref(),
        Some("HR001"),
        "{refused}"
    );
    assert!(!refused.is_retryable());
    let rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM horsies_tasks WHERE task_name = 'release_line.send'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rows, 0);
}

#[tokio::test]
async fn a_send_into_a_database_of_an_older_line_is_55h02_and_retryable() {
    let pool = migrated_pool().await;
    // The settled line of a database that a build of the line before this
    // one installed: the fence admits that line only.
    let older = RELEASE_LINE.as_sql() - 1;
    assert!(older >= 1, "this build's line is 1; no older line exists");
    sql::raw_sql(&format!(
        "UPDATE horsies_release_line SET settled_line = {older};
         CREATE OR REPLACE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
         LANGUAGE plpgsql VOLATILE AS $$
         BEGIN
             IF p_line = {older} THEN RETURN 'ADMITTED';
             ELSIF p_line < {older} THEN RETURN 'LINE_ADVANCED';
             ELSE RETURN 'LINE_NOT_YET_ADVANCED';
             END IF;
         END $$;"
    ))
    .execute(&pool)
    .await
    .expect("settle the database at the older line");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    assert_eq!(
        refused_code(&refused).as_deref(),
        Some("55H02"),
        "{refused}"
    );
    assert!(refused.is_retryable());
}

#[tokio::test]
async fn a_send_that_meets_a_dropped_function_after_the_advance_is_release_line_advanced() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    sql::raw_sql("ALTER FUNCTION horsies_enqueue_task RENAME TO horsies_enqueue_task_of_next_line")
        .execute(&pool)
        .await
        .expect("drop this build's signature, as an advance migration would");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the function is gone");

    match &refused {
        BrokerError::ReleaseLineAdvanced { stored, own, cause } => {
            assert_eq!(*own, RELEASE_LINE);
            assert_eq!(stored.as_sql(), RELEASE_LINE.as_sql() + 1);
            assert!(names_a_missing_object(cause), "{cause}");
        }
        other => panic!("expected ReleaseLineAdvanced, got {other:?}"),
    }
    assert!(!refused.is_retryable());
}

#[tokio::test]
async fn a_dropped_function_with_no_advance_keeps_the_server_refusal() {
    let pool = migrated_pool().await;
    sql::raw_sql("ALTER FUNCTION horsies_enqueue_task RENAME TO horsies_enqueue_task_elsewhere")
        .execute(&pool)
        .await
        .expect("drop the send function");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the function is gone");

    assert_eq!(
        refused_code(&refused).as_deref(),
        Some("42883"),
        "{refused}"
    );
}

#[tokio::test]
async fn a_dropped_function_with_no_line_table_keeps_the_server_refusal() {
    let pool = migrated_pool().await;
    sql::raw_sql(
        "ALTER FUNCTION horsies_enqueue_task RENAME TO horsies_enqueue_task_elsewhere;
         DROP FUNCTION horsies_release_line_state();",
    )
    .execute(&pool)
    .await
    .expect("drop the send function and the line read");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the function is gone");

    assert_eq!(
        refused_code(&refused).as_deref(),
        Some("42883"),
        "{refused}"
    );
}

#[tokio::test]
async fn a_cancel_that_meets_a_dropped_function_after_the_advance_is_release_line_advanced() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    sql::raw_sql("ALTER FUNCTION horsies_cancel_task RENAME TO horsies_cancel_task_of_next_line")
        .execute(&pool)
        .await
        .expect("drop this build's signature, as an advance migration would");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = broker
        .cancel_task(Uuid::from_u128(0x5e1), true)
        .await
        .expect_err("the function is gone");

    assert!(
        matches!(
            refused,
            CancelTaskError::Broker(BrokerError::ReleaseLineAdvanced { own, .. }) if own == RELEASE_LINE
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn the_stage_read_answers_the_stored_stage() {
    let pool = migrated_pool().await;
    let core = crate::broker::pools::core_pool_for_test_url(pool.url());
    assert_eq!(
        read_line_stage(&core).await.expect("read the stage"),
        LineStage::Settled { line: line(2) }
    );
    begin_advance_past_this_build(&pool).await;
    assert_eq!(
        read_line_stage(&core).await.expect("read the stage"),
        LineStage::Migrating {
            from: RELEASE_LINE,
            to: line(RELEASE_LINE.as_sql() + 1),
        }
    );
}

/// A failure that is not a server refusal never names a missing object, so
/// it is never read against the stored line.
#[test]
fn a_statement_that_was_not_sent_names_no_missing_object() {
    let failure = StatementFailure::NotSent {
        statement: "enqueue_task",
        cause: crate::db::NotSentCause::TransactionAborted {
            failed_statement: "earlier",
        },
    };
    assert!(!names_a_missing_object(&failure));
}
