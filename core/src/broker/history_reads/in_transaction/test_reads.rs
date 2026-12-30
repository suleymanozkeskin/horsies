//! The comparison of the reads in a transaction with the reads of a pool, for
//! the tests that have a run in the state that they want to read.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::super::{read_task_run_detail, read_task_run_input, HISTORY_READS_CHECKOUT_TAG};
use super::{read_task_run_detail_in, read_task_run_input_in, TaskRunRead};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::history::reads::{TaskReadOutcome, TaskRunDetail};
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_model::core::value_codec::ValueCodec;

/// The detail of the task run `task_run_id`, read in a `READ COMMITTED`
/// transaction of its own on a connection of `pool`.
pub(crate) async fn detail_in_a_transaction(pool: &CorePool, task_run_id: Uuid) -> TaskRunDetail {
    let read = TaskRunRead {
        task_run_id,
        known_retention_class_id: None,
        codec: None,
        codec_root_override: None,
    };
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline)
        .await
        .expect("a connection");
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    let found = read_task_run_detail_in(&mut tx, StatementLog::Off, read, deadline)
        .await
        .expect("the task run reads");
    tx.commit(deadline)
        .await
        .expect("the transaction stays usable");
    match found {
        TaskReadOutcome::Found(detail) => detail,
        TaskReadOutcome::Absent { reason, .. } => panic!("the task run is absent: {reason}"),
    }
}

/// Asserts that the detail and the input of a task run in an open
/// `READ COMMITTED` transaction are the ones that the reads of `pool` give,
/// and that the transaction stays usable, also after a leaf that does not
/// exist.
pub(crate) async fn assert_reads_as_on_the_pool(
    pool: &CorePool,
    task_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    codec: Option<&dyn ValueCodec>,
) {
    let log = StatementLog::Off;
    let class = known_retention_class_id;
    let detail = read_task_run_detail(pool, log, task_run_id, class, codec, None)
        .await
        .expect("the detail on the pool");
    let input = read_task_run_input(pool, log, task_run_id, class, codec, None)
        .await
        .expect("the input on the pool");
    let read = TaskRunRead {
        task_run_id,
        known_retention_class_id,
        codec,
        codec_root_override: None,
    };
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline)
        .await
        .expect("a connection");
    let mut tx = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("a transaction");
    let detail_in = read_task_run_detail_in(&mut tx, log, read, deadline)
        .await
        .expect("the detail in the transaction");
    let input_in = read_task_run_input_in(&mut tx, log, read, deadline)
        .await
        .expect("the input in the transaction");
    tx.commit(deadline)
        .await
        .expect("the transaction stays usable");
    assert_eq!(detail_in, detail);
    assert_eq!(input_in, input);
}
