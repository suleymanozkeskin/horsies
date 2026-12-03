use chrono::Utc;
use uuid::Uuid;

use super::*;
use crate::broker::enqueue_history_tests::migrated_pool;
use crate::broker::{CancelTaskError, PostgresBroker, SendKind};
use crate::core::config::retention::EnqueueRetention;
use crate::test_support::sql;
use crate::test_support::{
    begin_advance_past_this_build, migrating_to_this_build_behind_the_fence,
    record_the_refused_migration,
};

fn line(value: i32) -> ReleaseLine {
    ReleaseLine::from_stored(value).unwrap()
}

// ---------------------------------------------------------------------------
// Pure
// ---------------------------------------------------------------------------

/// The stage read of a producer write reads `horsies_release_line_stage()`,
/// whose body reads no `pg_locks` (the advance holder is read only by
/// `horsies_release_line_state()`, which it does not call). The statement
/// of the liveness probe has its own pin
/// (`worker::liveness::tests::the_liveness_probe_reads_no_lock_table`).
#[test]
fn the_probe_reads_the_stage_function_that_reads_no_lock_table() {
    let migration = include_str!("../../../migrations/1012_release_line.sql");
    assert_eq!(
        RELEASE_LINE_PROBE.sql(),
        "SELECT state, settled_line, target_line FROM horsies_release_line_stage()"
    );
    let start = migration
        .find("\nCREATE FUNCTION horsies_release_line_stage()")
        .expect("migration 1012 creates the stage function");
    let body = &migration[start..];
    let end = body.find("\n$$;").expect("the stage function body ends");
    let body = &body[..end];
    assert!(!body.contains("pg_locks"), "{body}");
    assert!(
        migration[migration
            .find("\nCREATE FUNCTION horsies_release_line_state()")
            .expect("migration 1012 creates the state function")..]
            .contains("pg_locks"),
        "the state function reads the holder"
    );
}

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
            MissingFunctionVerdict::LineAdvanced {
                past: PastLine::Newer {
                    stored: LineStage::Settled { line: line(3) },
                },
            },
        ),
        (
            LineStage::AdvanceRequested {
                from: line(3),
                to: line(4),
            },
            MissingFunctionVerdict::LineAdvanced {
                past: PastLine::Newer {
                    stored: LineStage::AdvanceRequested {
                        from: line(3),
                        to: line(4),
                    },
                },
            },
        ),
        (
            LineStage::Migrating {
                from: line(3),
                to: line(4),
            },
            MissingFunctionVerdict::LineAdvanced {
                past: PastLine::Newer {
                    stored: LineStage::Migrating {
                        from: line(3),
                        to: line(4),
                    },
                },
            },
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
            crate::SendKey::Unkeyed,
            EnqueueRetention::Default,
            Some(false),
            SendKind::First,
        )
        .await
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

/// The SQLSTATE of the refused statement under a fence refusal that the
/// line read named (`ReleaseLineAdvanced`, `ReleaseLineNotYetAdvanced`), or
/// `None` for another error.
fn fence_code(error: &BrokerError) -> Option<String> {
    match error {
        BrokerError::ReleaseLineAdvanced { cause, .. }
        | BrokerError::ReleaseLineNotYetAdvanced { cause, .. } => match cause.as_ref() {
            StatementFailure::StatementRefused { cause, .. } => {
                Some(cause.server_error().code().code().to_owned())
            }
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => None,
        },
        _ => None,
    }
}

/// A send that the fence refuses with `HR001` while the advance migrates
/// away from this build's line reads the stored stage once and is
/// `ReleaseLineAdvanced` with the target of the advance; it is not
/// retryable and writes nothing.
#[tokio::test]
async fn a_send_while_the_advance_migrates_away_from_this_line_is_release_line_advanced_and_writes_nothing(
) {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    let next = line(RELEASE_LINE.as_sql() + 1);
    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineAdvanced { past, own_line, .. }
                if *past == PastLine::Superseded { to_line: next } && *own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert_eq!(fence_code(&refused).as_deref(), Some("HR001"), "{refused}");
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
async fn a_send_into_a_database_of_an_older_line_is_release_line_not_yet_advanced_and_retryable() {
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

    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineNotYetAdvanced {
                stored: StoredLine::Stage(LineStage::Settled { line: settled }),
                own_line,
                ..
            } if *settled == line(older) && *own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert_eq!(fence_code(&refused).as_deref(), Some("55H02"), "{refused}");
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
        BrokerError::ReleaseLineAdvanced {
            past,
            own_line,
            cause,
        } => {
            assert_eq!(*own_line, RELEASE_LINE);
            assert_eq!(
                *past,
                PastLine::Superseded {
                    to_line: line(RELEASE_LINE.as_sql() + 1),
                }
            );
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
            CancelTaskError::Broker(BrokerError::ReleaseLineAdvanced { own_line, .. }) if own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
}

#[tokio::test]
async fn the_stage_read_answers_the_stored_stage() {
    let pool = migrated_pool().await;
    let core = crate::broker::pools::core_pool_for_test_url(pool.url());
    assert_eq!(
        read_line_stage(&core, core.caller_work_deadline())
            .await
            .expect("read the stage"),
        LineStage::Settled { line: RELEASE_LINE }
    );
    begin_advance_past_this_build(&pool).await;
    assert_eq!(
        read_line_stage(&core, core.caller_work_deadline())
            .await
            .expect("read the stage"),
        LineStage::Migrating {
            from: RELEASE_LINE,
            to: line(RELEASE_LINE.as_sql() + 1),
        }
    );
}

/// The line read after a missing function runs within the deadline of the
/// write that met it: with that deadline spent, the read is not sent, and
/// the refusal stays as it was, although the database moved past this
/// build's line. A read with a deadline of its own would answer
/// `ReleaseLineAdvanced`.
#[tokio::test]
async fn the_line_read_after_a_missing_function_runs_within_the_write_deadline() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    sql::raw_sql("ALTER FUNCTION horsies_enqueue_task RENAME TO horsies_enqueue_task_of_next_line")
        .execute(&pool)
        .await
        .expect("drop this build's signature, as an advance migration would");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refused = send(&broker).await.expect_err("the function is gone");
    let BrokerError::ReleaseLineAdvanced { cause, .. } = refused else {
        panic!("expected ReleaseLineAdvanced, got {refused:?}");
    };
    let core = crate::broker::pools::core_pool_for_test_url(pool.url());

    let spent = WorkDeadline::caller_work(std::time::Duration::ZERO);
    let kept = classify_producer_failure(&core, *cause, spent).await;

    assert_eq!(refused_code(&kept).as_deref(), Some("42883"), "{kept}");
}

/// A workflow pause, resume and cancel of this build while the advance
/// migrates away from its line are refused by the fence with `HR001`, not
/// retryable, and write nothing.
#[tokio::test]
async fn a_workflow_pause_resume_or_cancel_while_the_advance_migrates_is_release_line_advanced() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let workflow_id = Uuid::from_u128(0x5e2);
    let source = crate::test_support::child_specs::TestChildSpecs::empty();

    let paused = broker.pause_workflow(workflow_id).await;
    let cancelled = broker.cancel_workflow(workflow_id).await;
    let resumed = broker.resume_client_workflow(workflow_id, &source).await;

    for (operation, refused) in [
        ("pause", paused.map(|_| ())),
        ("cancel", cancelled.map(|_| ())),
        ("resume", resumed.map(|_| ())),
    ] {
        let error = refused.expect_err(operation);
        let crate::WorkflowHandleError::DatabaseOperationFailed {
            retryable,
            cause: crate::workflow_engine::WorkflowError::Broker(cause),
            ..
        } = &error
        else {
            panic!("{operation}: expected a refused statement, got {error:?}");
        };
        assert!(
            matches!(cause, BrokerError::ReleaseLineAdvanced { own_line, .. } if *own_line == RELEASE_LINE),
            "{operation}: {cause:?}"
        );
        assert_eq!(fence_code(cause).as_deref(), Some("HR001"), "{operation}");
        assert!(!retryable, "{operation}");
    }
}

/// A workflow pause, resume and cancel that meet a function that the advance
/// dropped are `ReleaseLineAdvanced`.
#[tokio::test]
async fn a_workflow_pause_resume_or_cancel_that_meets_a_dropped_function_is_release_line_advanced()
{
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    sql::raw_sql(
        "ALTER FUNCTION horsies_workflow_pause RENAME TO horsies_workflow_pause_of_next_line;
         ALTER FUNCTION horsies_workflow_cancel RENAME TO horsies_workflow_cancel_of_next_line;
         ALTER FUNCTION horsies_workflow_resume RENAME TO horsies_workflow_resume_of_next_line;",
    )
    .execute(&pool)
    .await
    .expect("drop this build's signatures, as an advance migration would");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let workflow_id = Uuid::from_u128(0x5e3);
    let source = crate::test_support::child_specs::TestChildSpecs::empty();

    let paused = broker.pause_workflow(workflow_id).await;
    let cancelled = broker.cancel_workflow(workflow_id).await;
    let resumed = broker.resume_client_workflow(workflow_id, &source).await;

    for (operation, refused) in [
        ("pause", paused.map(|_| ())),
        ("cancel", cancelled.map(|_| ())),
        ("resume", resumed.map(|_| ())),
    ] {
        let error = refused.expect_err(operation);
        assert!(
            matches!(
                &error,
                crate::WorkflowHandleError::DatabaseOperationFailed {
                    retryable: false,
                    cause: crate::workflow_engine::WorkflowError::Broker(
                        BrokerError::ReleaseLineAdvanced { own_line, .. }
                    ),
                    ..
                } if *own_line == RELEASE_LINE
            ),
            "{operation}: {error:?}"
        );
    }
}

/// The SQL bound of a declared outage tolerance in migration 1012 (the
/// liveness column CHECK and the argument check of the take) is the core's
/// largest declared duration.
#[test]
fn the_outage_tolerance_bound_of_the_migration_is_the_largest_declared_duration() {
    let text = crate::broker::migrations::LATER_MIGRATION_FILES[11].2;
    let largest = crate::core::config::outage_tolerance::OUTAGE_DURATION_MAX_MS;
    for pinned in [
        format!("outage_tolerance_ms BETWEEN 0 AND {largest})"),
        format!("p_outage_tolerance_ms > {largest}"),
        format!("the outage tolerance 0 to {largest} ms"),
    ] {
        assert_eq!(text.matches(&pinned).count(), 1, "{pinned}");
    }
}

/// A producer refused for a missing history leaf (`55H01`, a reader that
/// names a leaf whose relation is gone) does not name a missing object: the
/// refusal is not read against the stored line, and stays retryable.
#[tokio::test]
async fn a_refusal_for_a_missing_history_leaf_names_no_missing_object() {
    let failure = StatementFailure::StatementRefused {
        statement: "enqueue_task",
        cause: crate::db::RefusalCause::Server(Box::new(
            crate::test_support::raised_server_error("55H01", "history leaf missing").await,
        )),
    };
    assert!(!names_a_missing_object(&failure));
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

/// A statement that never reached the server is not a refusal of the write
/// fence.
#[test]
fn a_statement_that_was_not_sent_is_not_a_fence_refusal() {
    let failure = StatementFailure::NotSent {
        statement: "enqueue_task",
        cause: crate::db::NotSentCause::TransactionAborted {
            failed_statement: "earlier",
        },
    };
    assert_eq!(fence_failure_of(&failure), FenceFailure::NotFence);
}

/// Each fence refusal after the stage read: `HR001` with a stage past this
/// build's line is `LineAdvanced`; `HR001` with a stage that is not past it
/// keeps the refusal; `55H02` is `LineNotYetAdvanced`, whatever the stage.
#[test]
fn each_fence_refusal_names_the_stage_read_after_it() {
    let own = line(5);
    for (advanced, past) in [
        (
            LineStage::Settled { line: line(6) },
            PastLine::Newer {
                stored: LineStage::Settled { line: line(6) },
            },
        ),
        (
            LineStage::Migrating {
                from: own,
                to: line(7),
            },
            PastLine::Superseded { to_line: line(7) },
        ),
    ] {
        assert_eq!(
            fence_verdict(FenceRefusal::LineAdvanced, advanced, own),
            FenceVerdict::LineAdvanced { past },
            "{advanced}"
        );
    }
    for disagrees in [
        LineStage::Settled { line: own },
        LineStage::Settled { line: line(4) },
        LineStage::NotSettled,
        LineStage::AdvanceRequested {
            from: own,
            to: line(6),
        },
    ] {
        assert_eq!(
            fence_verdict(FenceRefusal::LineAdvanced, disagrees, own),
            FenceVerdict::StageDisagrees,
            "{disagrees}"
        );
    }
    for stage in [
        LineStage::Settled { line: line(4) },
        LineStage::NotSettled,
        LineStage::Migrating {
            from: own,
            to: line(6),
        },
    ] {
        assert_eq!(
            fence_verdict(FenceRefusal::LineNotYetAdvanced, stage, own),
            FenceVerdict::LineNotYetAdvanced,
            "{stage}"
        );
    }
}

/// Settles the database of `pool` at the line before this build's, with a
/// fence that admits that line only. Returns the older line.
async fn settle_at_the_older_line(pool: &sql::TestPool) -> i32 {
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
    .execute(pool)
    .await
    .expect("settle the database at the older line");
    older
}

/// A send that the fence refuses with `55H02` while the advance to this
/// build's line migrates, and the line records a refused migration of the
/// advance: the classification reads the record and the send is
/// `ReleaseLineMigrationFailed` with the record. Not retryable; nothing is
/// written.
#[tokio::test]
async fn a_send_while_a_recorded_migration_failure_stops_the_advance_names_the_failure() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    let recorded: String = sql::query_scalar(
        "SELECT horsies_record_line_migration_failure($1, 1024, '23505', 'a test refusal')",
    )
    .bind(RELEASE_LINE.as_sql())
    .fetch_one(&pool)
    .await
    .expect("record a refused migration");
    assert_eq!(recorded, "RECORDED");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineMigrationFailed(failed)
                if failed.from == line(RELEASE_LINE.as_sql() - 1)
                    && failed.to == RELEASE_LINE
                    && failed.own_line == RELEASE_LINE
                    && failed.version == 1024
                    && failed.sqlstate.as_str() == "23505"
                    && failed.failure == "a test refusal"
        ),
        "{refused:?}"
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

/// A `55H02` whose read finds an advance that migrates away from this
/// build's line (the line moved on between the fence and the read) reads no
/// failure record: a recorded failure of that advance is not the refusal of
/// this build, which is `ReleaseLineNotYetAdvanced` with the migrating stage.
#[tokio::test]
async fn a_send_refused_while_an_advance_away_from_this_line_migrates_reads_no_record() {
    let pool = migrated_pool().await;
    let own = RELEASE_LINE.as_sql();
    sql::raw_sql(&format!(
        "UPDATE horsies_release_line \
         SET state = 'MIGRATING', settled_line = {own}, target_line = {target}, \
             requested_at = now(), requested_by = 'release line test', migrating_at = now();
         CREATE OR REPLACE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
         LANGUAGE plpgsql VOLATILE AS $$
         BEGIN
             RETURN 'LINE_NOT_YET_ADVANCED';
         END $$;",
        target = own + 1,
    ))
    .execute(&pool)
    .await
    .expect("move the stored line to MIGRATING away from this build's line");
    let recorded: String = sql::query_scalar(
        "SELECT horsies_record_line_migration_failure($1, 1024, '23505', 'a test refusal')",
    )
    .bind(own + 1)
    .fetch_one(&pool)
    .await
    .expect("record a refused migration");
    assert_eq!(recorded, "RECORDED");
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineNotYetAdvanced {
                stored: StoredLine::Stage(LineStage::Migrating { from, .. }),
                own_line,
                ..
            } if *from == RELEASE_LINE && *own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
}

/// The refusal of a process of this build while the advance from the line
/// before it migrates to this build's line.
fn not_yet_advanced_by_the_migrating_advance() -> ReleaseLineRefusal {
    ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::Stage(LineStage::Migrating {
            from: line(RELEASE_LINE.as_sql() - 1),
            to: RELEASE_LINE,
        }),
        own_line: RELEASE_LINE,
    }
}

/// A refusal as not yet advanced that a process met outside the check at
/// the first operation names the recorded failure of the advance that
/// migrates: [`refused_with_record_on_pool`] reads the record once.
#[tokio::test]
async fn a_refusal_met_outside_the_check_names_a_recorded_failure() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    record_the_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refusal = not_yet_advanced_by_the_migrating_advance();

    let error = broker.refused_with_record(refusal).await;

    assert!(
        matches!(
            &error,
            LineCheckError::MigrationFailed(failed)
                if failed.from == line(RELEASE_LINE.as_sql() - 1)
                    && failed.to == RELEASE_LINE
                    && failed.own_line == RELEASE_LINE
                    && failed.version == 1024
                    && failed.sqlstate.as_str() == "23505"
                    && failed.failure == "a test refusal"
        ),
        "{error:?}"
    );
}

/// With no recorded failure the refusal stays as it was.
#[tokio::test]
async fn a_refusal_met_outside_the_check_with_no_record_stays() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refusal = not_yet_advanced_by_the_migrating_advance();

    let error = broker.refused_with_record(refusal).await;

    assert!(
        matches!(&error, LineCheckError::Refused(kept) if *kept == refusal),
        "{error:?}"
    );
}

/// A read of the record that fails keeps the refusal.
#[tokio::test]
async fn a_refusal_met_outside_the_check_whose_record_read_fails_stays() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    make_the_record_read_fail(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refusal = not_yet_advanced_by_the_migrating_advance();

    let error = broker.refused_with_record(refusal).await;

    assert!(
        matches!(&error, LineCheckError::Refused(kept) if *kept == refusal),
        "{error:?}"
    );
}

/// A refusal whose stored line does not migrate away from a line below this
/// build's reads no record, even when the database records a failure.
#[tokio::test]
async fn a_refusal_of_an_advance_from_this_line_reads_no_record() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    record_the_refused_migration(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refusal = ReleaseLineRefusal::NotYetAdvanced {
        stored: StoredLine::Stage(LineStage::Migrating {
            from: RELEASE_LINE,
            to: line(RELEASE_LINE.as_sql() + 1),
        }),
        own_line: RELEASE_LINE,
    };

    let error = broker.refused_with_record(refusal).await;

    assert!(
        matches!(&error, LineCheckError::Refused(kept) if *kept == refusal),
        "{error:?}"
    );
}

/// Drops the ledger row of the newest migration on `pool`, so the install
/// finds one pending migration and takes the install lock. The install under
/// the lock reads the stored line before it applies that migration.
async fn leave_the_newest_migration_pending(pool: &sql::TestPool) {
    let dropped = sql::query(
        "DELETE FROM horsies_migrations \
         WHERE version = (SELECT max(version) FROM horsies_migrations)",
    )
    .execute(pool)
    .await
    .expect("drop the ledger row of the newest migration");
    assert_eq!(dropped.rows_affected(), 1);
}

/// The install under the install lock, which refuses a process of this
/// build while the advance to its line migrates, names the recorded failure
/// of that advance. The admission is given: the check before the lock has
/// run, and the advance began after it.
#[tokio::test]
async fn an_install_refused_under_the_install_lock_names_a_recorded_failure() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    record_the_refused_migration(&pool).await;
    leave_the_newest_migration_pending(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = broker
        .install_after_admission(LineRole::Other, LineAdmission::Current)
        .await
        .expect_err("the install lock read refuses the process");

    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineMigrationFailed(failed)
                if failed.to == RELEASE_LINE && failed.version == 1024
        ),
        "{refused:?}"
    );
    assert!(!refused.is_retryable());
}

/// The same install with no recorded failure stays
/// `ReleaseLineNotYetAdvanced`.
#[tokio::test]
async fn an_install_refused_under_the_install_lock_with_no_record_stays_not_yet_advanced() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    leave_the_newest_migration_pending(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = broker
        .install_after_admission(LineRole::Other, LineAdmission::Current)
        .await
        .expect_err("the install lock read refuses the process");

    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLine(ReleaseLineRefusal::NotYetAdvanced { .. })
        ),
        "{refused:?}"
    );
}

/// Replaces `horsies_release_line_records()` by a function that raises, so
/// a read of the failure record fails.
async fn make_the_record_read_fail(pool: &sql::TestPool) {
    sql::raw_sql(
        "CREATE OR REPLACE FUNCTION horsies_release_line_records()
         RETURNS TABLE(
             holder_free_seen_at timestamp with time zone,
             migration_failed_at timestamp with time zone,
             migration_failed_version bigint,
             migration_failed_sqlstate text,
             migration_failure text
         )
         LANGUAGE plpgsql STABLE AS $$
         BEGIN
             RAISE EXCEPTION 'the records of the line are not readable in this test';
         END $$;",
    )
    .execute(pool)
    .await
    .expect("make the read of the failure record fail");
}

/// The same refusal with no recorded failure stays
/// `ReleaseLineNotYetAdvanced` with the migrating stage: retryable after
/// the advance settles.
#[tokio::test]
async fn a_send_while_the_advance_to_this_line_migrates_with_no_record_is_not_yet_advanced() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    let migrating = StoredLine::Stage(LineStage::Migrating {
        from: line(RELEASE_LINE.as_sql() - 1),
        to: RELEASE_LINE,
    });
    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineNotYetAdvanced { stored, own_line, .. }
                if *stored == migrating && *own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert_eq!(fence_code(&refused).as_deref(), Some("55H02"), "{refused}");
    assert!(refused.is_retryable());
}

/// A read of the failure record that fails (here the records function
/// raises) keeps the refusal of a send as `ReleaseLineNotYetAdvanced` with
/// the migrating stage: the refusal is true either way.
#[tokio::test]
async fn a_send_whose_failure_record_read_fails_stays_not_yet_advanced() {
    let pool = migrated_pool().await;
    migrating_to_this_build_behind_the_fence(&pool).await;
    make_the_record_read_fail(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);

    let refused = send(&broker).await.expect_err("the fence refuses the send");

    assert!(
        matches!(
            &refused,
            BrokerError::ReleaseLineNotYetAdvanced {
                stored: StoredLine::Stage(LineStage::Migrating { to, .. }),
                own_line,
                ..
            } if *to == RELEASE_LINE && *own_line == RELEASE_LINE
        ),
        "{refused:?}"
    );
    assert_eq!(fence_code(&refused).as_deref(), Some("55H02"), "{refused}");
}

/// An `HR001` of the fence whose line read fails (the deadline of the
/// write is spent, so the read is not sent) keeps the server's refusal:
/// a statement failure with `HR001`, not retryable.
#[tokio::test]
async fn an_hr001_whose_line_read_fails_keeps_the_server_refusal() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refused = send(&broker).await.expect_err("the fence refuses the send");
    let BrokerError::ReleaseLineAdvanced { cause, .. } = refused else {
        panic!("expected ReleaseLineAdvanced, got {refused:?}");
    };
    let core = crate::broker::pools::core_pool_for_test_url(pool.url());

    let spent = WorkDeadline::caller_work(std::time::Duration::ZERO);
    let kept = classify_producer_failure(&core, *cause, spent).await;

    assert_eq!(refused_code(&kept).as_deref(), Some("HR001"), "{kept}");
    assert!(!kept.is_retryable());
}

/// A `55H02` of the fence whose line read fails keeps the server's refusal:
/// a statement failure with `55H02`, retryable by its class.
#[tokio::test]
async fn a_55h02_whose_line_read_fails_keeps_the_server_refusal() {
    let pool = migrated_pool().await;
    let _older = settle_at_the_older_line(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let refused = send(&broker).await.expect_err("the fence refuses the send");
    let BrokerError::ReleaseLineNotYetAdvanced { cause, .. } = refused else {
        panic!("expected ReleaseLineNotYetAdvanced, got {refused:?}");
    };
    let core = crate::broker::pools::core_pool_for_test_url(pool.url());

    let spent = WorkDeadline::caller_work(std::time::Duration::ZERO);
    let kept = classify_producer_failure(&core, *cause, spent).await;

    assert_eq!(refused_code(&kept).as_deref(), Some("55H02"), "{kept}");
    assert!(kept.is_retryable());
}

/// A task cancel of this build while the advance migrates away from its
/// line: the fence refuses it (`HR001`), and the cancel's own wiring reads
/// the line: `CancelTaskError::Broker(ReleaseLineAdvanced)` with the stored
/// stage.
#[tokio::test]
async fn a_task_cancel_while_the_advance_migrates_is_release_line_advanced() {
    let pool = migrated_pool().await;
    begin_advance_past_this_build(&pool).await;
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let superseded = PastLine::Superseded {
        to_line: line(RELEASE_LINE.as_sql() + 1),
    };

    let refused = broker
        .cancel_task(Uuid::from_u128(0x5e3), true)
        .await
        .expect_err("the fence refuses the cancel");

    match &refused {
        CancelTaskError::Broker(
            error @ BrokerError::ReleaseLineAdvanced { past, own_line, .. },
        ) => {
            assert_eq!(*past, superseded);
            assert_eq!(*own_line, RELEASE_LINE);
            assert_eq!(fence_code(error).as_deref(), Some("HR001"), "{error}");
        }
        other => panic!("expected ReleaseLineAdvanced, got {other:?}"),
    }
}
