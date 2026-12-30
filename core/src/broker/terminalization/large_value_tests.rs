//! The work of the server for the end of a run with a large value: the end
//! function reads the value where it is stored, and no step before that keeps it.

use super::tests::{seed_error_codes, send_and_begin};
use super::*;
use crate::broker::core_rows::query_on;
use crate::test_support::task_send_fixture::TaskSendFixture;

/// A value above the working memory of a statement (`work_mem`, 4 MiB by
/// default), and within the payload limit of a pooled connection. A step of a
/// statement that keeps it writes it to a temporary file.
const LARGE_VALUE_BYTES: usize = 6 * 1_048_576;

/// Sends the counts of this session to the statistics of the database.
static FLUSH_STATISTICS: TypedStatement = TypedStatement::new(
    "test_flush_statistics",
    "SELECT pg_stat_force_next_flush()",
    &[],
);

static TEMPORARY_BYTES: TypedStatement = TypedStatement::new(
    "test_temporary_bytes",
    "SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()",
    &[],
);

/// A statement with one step that keeps `$1`.
static KEEP_IN_A_STEP: TypedStatement = TypedStatement::new(
    "test_keep_in_a_step",
    "WITH kept AS MATERIALIZED (SELECT $1::bytea AS value) \
     SELECT length(a.value) + length(b.value) FROM kept a, kept b",
    &[ParameterType::Bytea],
);

/// The bytes of temporary files that the statements of this database wrote so
/// far, the ones of `connection` among them.
async fn temporary_bytes(connection: &mut PooledConnection, deadline: WorkDeadline) -> i64 {
    let flush = FLUSH_STATISTICS.bind().finish();
    let _flushed = query_on(connection, StatementLog::Off, &flush, deadline)
        .await
        .expect("flush the statistics");
    let read = TEMPORARY_BYTES.bind().finish();
    let rows = query_on(connection, StatementLog::Off, &read, deadline)
        .await
        .expect("read the statistics");
    rows[0].get(0)
}

/// The temporary bytes that the end of a begun run as `kind` writes.
async fn temporary_bytes_of_an_end(
    fx: &TaskSendFixture,
    connection: &mut PooledConnection,
    kind: EndTaskRunKind,
) -> i64 {
    let deadline = fx.core.caller_work_deadline();
    let retried = matches!(kind, EndTaskRunKind::Failed { retry: Some(_), .. });
    let fence = send_and_begin(fx, "large", 2, None, None).await;
    let item = EndTaskRunItem {
        kind,
        ..EndTaskRunItem::worker_completed(fence, fx.period_14d_class, None)
    };
    let before = temporary_bytes(connection, deadline).await;
    let mut tx = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ended = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&item),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the end");
    tx.commit(deadline).await.expect("commit");
    assert!(
        matches!(
            ended.results[0].1,
            EndTaskRunItemOutcome::Applied {
                converted_to_result_too_large: false,
                ..
            }
        ),
        "{:?}",
        ended.results[0].1
    );
    assert_eq!(ended.results[0].1.is_retry(), retried);
    temporary_bytes(connection, deadline).await - before
}

/// The end of an attempt with a large result, and with large error data, writes
/// no temporary file: each step or sort of the end function that kept the value
/// would write it once more. The control shows that the count sees such a step.
#[tokio::test]
async fn the_end_of_a_run_with_a_large_value_keeps_it_in_no_step() {
    let fx = TaskSendFixture::new().await;
    seed_error_codes(&fx).await;
    let large = vec![b'1'; LARGE_VALUE_BYTES];
    let deadline = fx.core.caller_work_deadline();
    let mut connection = fx
        .core
        .checkout_before(EndBatchOptions::default().checkout_class, deadline)
        .await
        .expect("checkout");

    let before = temporary_bytes(&mut connection, deadline).await;
    let _kept = query_on(
        &mut connection,
        StatementLog::Off,
        &KEEP_IN_A_STEP.bind().value(&large).finish(),
        deadline,
    )
    .await
    .expect("the control");
    let of_the_control = temporary_bytes(&mut connection, deadline).await - before;
    assert!(
        usize::try_from(of_the_control).is_ok_and(|bytes| bytes >= LARGE_VALUE_BYTES),
        "a step that keeps the value writes it to a temporary file: {of_the_control} bytes"
    );

    let result = EndTaskRunKind::Completed {
        result: Some(PlainStoredValue::of_plain(&large)),
    };
    let failed = |retry| EndTaskRunKind::Failed {
        error_code: "CUSTOM_TRANSIENT".to_owned(),
        error_message: None,
        error_data: Some(large.clone()),
        retry,
    };
    let retry = EndTaskRunRetry {
        delay: Duration::ZERO,
        retry_route_id: None,
        next_suspect_count: None,
    };
    for (name, kind) in [
        ("result", result),
        ("error data", failed(None)),
        ("error data of a retried attempt", failed(Some(retry))),
    ] {
        assert_eq!(
            temporary_bytes_of_an_end(&fx, &mut connection, kind).await,
            0,
            "the end with a large {name}"
        );
    }
}
