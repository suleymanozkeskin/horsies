//! The statement log of `echo`: one INFO event per statement on the target
//! `perennial.sql` with `echo` on, no event with `echo` off.

use super::*;
use crate::test_support::{CapturedEvent, LogCapture};
use perennial_core_db::db::{ParameterType, SqlIdentifier};

const STATEMENT_LOG_TARGET: &str = "perennial.sql";

static PROBE: TypedStatement = TypedStatement::new(
    "statement_log_probe",
    "SELECT task_id FROM perennial_tasks WHERE queue_name = $1",
    &[ParameterType::Text],
);

fn detach_ddl() -> PartitionDdl {
    PartitionDdl::DetachConcurrently {
        parent: SqlIdentifier::parse("perennial_task_history").expect("a valid identifier"),
        leaf: SqlIdentifier::parse("perennial_task_history_p20261117").expect("a valid identifier"),
    }
}

/// The one event of `capture`, which must be an INFO event of the statement
/// log: the SQL text is its message, and its only field is the statement
/// name (no bound value).
fn the_one_statement_event(capture: &LogCapture) -> CapturedEvent {
    let [event]: [CapturedEvent; 1] = capture
        .events()
        .try_into()
        .expect("exactly one event per statement");
    assert_eq!(event.level, tracing::Level::INFO);
    assert_eq!(event.target, STATEMENT_LOG_TARGET);
    event
}

#[test]
fn echo_on_logs_each_statement_at_info_on_perennial_sql() {
    let capture = LogCapture::new();
    let _default = capture.set_default();

    StatementLog::from_echo(true).log(&PROBE);

    let event = the_one_statement_event(&capture);
    assert_eq!(event.message, PROBE.sql());
    assert_eq!(
        event.fields,
        vec![("statement".to_owned(), "statement_log_probe".to_owned())]
    );
}

#[test]
fn echo_on_logs_each_partition_ddl_at_info_on_perennial_sql() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let ddl = detach_ddl();

    StatementLog::from_echo(true).log_ddl(&ddl);

    let event = the_one_statement_event(&capture);
    assert_eq!(event.message, ddl.sql());
    assert_eq!(
        event.fields,
        vec![(
            "statement".to_owned(),
            "detach_partition_concurrently".to_owned()
        )]
    );
}

#[test]
fn echo_off_logs_no_statement() {
    let capture = LogCapture::new();
    let _default = capture.set_default();

    StatementLog::from_echo(false).log(&PROBE);
    StatementLog::from_echo(false).log_ddl(&detach_ddl());

    assert_eq!(capture.events(), Vec::<CapturedEvent>::new());
}

// ---------------------------------------------------------------------------
// The rollback of a transaction that a failed statement left behind
// ---------------------------------------------------------------------------

static ROLLBACK_PROBE: TypedStatement =
    TypedStatement::new("rollback_probe", "SELECT 1::int4 AS one", &[]);

static REFUSED_STATEMENT: TypedStatement = TypedStatement::new(
    "rollback_refused_statement",
    "SELECT (1 / ($1::int4 - 1))::int4",
    &[ParameterType::Int4],
);

/// A statement with a deadline that has passed is not sent: the transaction
/// is broken and its connection discarded. The rollback answers `Ok`, as
/// every error branch of a broker unit of work expects, and does not panic.
#[tokio::test]
async fn a_rollback_after_a_statement_that_was_not_sent_answers_ok_and_commits_nothing() {
    use perennial_core_db::db::{IsolationLevel, WorkDeadline};
    let fixture = crate::test_support::task_send_fixture::TaskSendFixture::new().await;
    let deadline = fixture.core.caller_work_deadline();
    let mut conn = checkout_batch(&fixture.core, &ROLLBACK_PROBE, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let passed = WorkDeadline::caller_work(std::time::Duration::ZERO);
    let failed = query_in(
        &mut tx,
        StatementLog::Off,
        &ROLLBACK_PROBE.bind().finish(),
        passed,
    )
    .await;
    assert!(
        matches!(failed, Err(StatementFailure::NotSent { .. })),
        "{failed:?}"
    );
    let rolled_back = roll_back(tx, deadline).await;
    assert!(rolled_back.is_ok(), "{rolled_back:?}");
}

/// A statement that the server refuses aborts the transaction. The rollback
/// ends it with a `ROLLBACK`, and the connection serves the next unit of work.
#[tokio::test]
async fn a_rollback_after_a_statement_that_the_server_refused_keeps_the_connection() {
    use perennial_core_db::db::IsolationLevel;
    let fixture = crate::test_support::task_send_fixture::TaskSendFixture::new().await;
    let deadline = fixture.core.caller_work_deadline();
    let mut conn = checkout_batch(&fixture.core, &REFUSED_STATEMENT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let one = 1_i32;
    let failed = query_in(
        &mut tx,
        StatementLog::Off,
        &REFUSED_STATEMENT.bind().value(&one).finish(),
        deadline,
    )
    .await;
    assert!(
        matches!(failed, Err(StatementFailure::StatementRefused { .. })),
        "{failed:?}"
    );
    roll_back(tx, deadline)
        .await
        .expect("the rollback ends the aborted transaction");
    let mut next = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("the connection runs the next transaction");
    let rows = query_in(
        &mut next,
        StatementLog::Off,
        &ROLLBACK_PROBE.bind().finish(),
        deadline,
    )
    .await
    .expect("the probe runs");
    assert_eq!(rows.len(), 1);
    roll_back(next, deadline).await.expect("rollback");
}

/// A column that the table requires and that a row lacks is a shape error
/// that names the statement and the column, never a default.
#[test]
fn a_required_column_that_is_missing_is_a_shape_error_naming_its_statement_and_column() {
    let refused = required_column::<i16>("probe_statement", "intended_end", None)
        .expect_err("a missing required column is refused");
    let RowDecodeError::Shape { statement, reason } = refused else {
        panic!("a shape error, got {refused:?}");
    };
    assert_eq!(statement, "probe_statement");
    assert!(reason.contains("intended_end"), "{reason}");
    assert_eq!(
        required_column("probe_statement", "intended_end", Some(8_i16)).expect("a present value"),
        8
    );
}

/// A count that a statement read is refused when it is negative or above
/// the range of its reader; it is never read as zero.
#[test]
fn a_negative_count_is_a_shape_error_and_never_zero() {
    assert_eq!(
        count_column::<u64>("probe", "n", 7_i64).expect("a count"),
        7
    );
    assert_eq!(count_column::<u32>("probe", "n", 0_i32).expect("zero"), 0);
    for bad in [-1_i64, i64::MIN] {
        assert!(matches!(
            count_column::<u64>("probe", "n", bad),
            Err(RowDecodeError::Shape {
                statement: "probe",
                ..
            })
        ));
    }
    assert!(matches!(
        count_column::<u16>("probe", "n", 70_000_i64),
        Err(RowDecodeError::Shape { .. })
    ));
}

#[test]
fn non_negative_age_seconds_refuses_non_finite_values_and_clamps_finite_negative_to_zero() {
    assert_eq!(
        non_negative_age_seconds(-3.0).expect("finite negative clamps"),
        std::time::Duration::ZERO
    );
    assert_eq!(
        non_negative_age_seconds(2.5).expect("positive age"),
        std::time::Duration::from_millis(2_500)
    );
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(non_negative_age_seconds(bad).is_err(), "{bad}");
    }
}
