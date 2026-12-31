//! The task runs, entry moves and row reads that the task path race tests
//! share. They run on the task send fixture: one registered worker, the
//! plain task `plain_task` and the limited task [`LIMITED_TASK`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::count;
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendLimitDisposition, SendMode,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// A task with no run limit.
pub(super) const PLAIN_TASK: &str = "plain_task";
/// A task of the run limit [`LIMIT`]: one place, a full key waits, one key
/// for the whole limit.
pub(super) const LIMITED_TASK: &str = "wait_delayed_task";
/// The run limit of [`LIMITED_TASK`].
pub(super) const LIMIT: &str = "wait_delayed";

/// A send item of [`PLAIN_TASK`] in the fixture's 14-day class.
pub(super) fn plain_item(fx: &TaskSendFixture, tag: &str) -> TaskSendItem {
    TaskSendItem::new(PLAIN_TASK, fx.period_14d_class, tag.as_bytes().to_vec())
}

/// A send item of [`LIMITED_TASK`] in the fixture's 14-day class.
pub(super) fn limited_item(fx: &TaskSendFixture, tag: &str) -> TaskSendItem {
    let mut item = TaskSendItem::new(LIMITED_TASK, fx.period_14d_class, tag.as_bytes().to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(LIMIT));
    item
}

/// Sends `item` and returns the new task run and its limit disposition;
/// panics on any other answer.
pub(super) async fn sent(
    fx: &TaskSendFixture,
    item: &TaskSendItem,
) -> (Uuid, SendLimitDisposition) {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("a valid send");
    let answer = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send");
    match answer.item {
        SendItemOutcome::Sent {
            task_run_id, limit, ..
        } => (task_run_id, limit),
        other @ SendItemOutcome::Replayed { .. } => {
            panic!("expected a new task run, got {other:?}")
        }
    }
}

/// Moves the entry of `task_run_id` to `state` (2 claimed, 3 begun) for the
/// fixture's worker with a new claim generation, as a claim and a begin
/// write it; returns the attempt's fence.
pub(super) async fn take_entry(
    fx: &TaskSendFixture,
    observer: &Client,
    task_run_id: Uuid,
    state: i16,
) -> AttemptFence {
    let generation: i64 = observer
        .query_one(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = $3::smallint, worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = CASE WHEN $3::smallint = 3 THEN perennial.perennial_now() END, \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 RETURNING claim_generation",
            &[&task_run_id, &fx.ids.worker_id, &state],
        )
        .await
        .expect("move the entry")
        .get(0);
    AttemptFence::new(task_run_id, generation, fx.ids.worker_id, 1).expect("a valid fence")
}

/// The first error code id of the built-in codes that
/// [`register_built_in_codes`] writes.
const BUILT_IN_CODE_FIRST_ID: i32 = 7_000;

/// Registers every built-in error code, as a worker's registration does; the
/// task send fixture registers only the codes of a send.
pub(super) async fn register_built_in_codes(observer: &Client) {
    for (offset, code) in (0_i32..).zip(BuiltInCode::ALL.iter()) {
        let _written = observer
            .execute(
                "INSERT INTO perennial.perennial_error_codes (error_code_id, code) VALUES ($1, $2) \
                 ON CONFLICT (code) DO NOTHING",
                &[&(BUILT_IN_CODE_FIRST_ID + offset), &code.as_str()],
            )
            .await
            .expect("register a built-in error code");
    }
}

/// The options id of [`retry_on_worker_loss`].
const RETRY_ON_WORKER_LOSS_OPTIONS_ID: i32 = 9_101;

/// Stores task options whose retry rule lists `ATTEMPT_LOST_WITH_WORKER`
/// and points `task_run_id` at them: the reaper admits a retry of its begun
/// attempt while attempts remain.
pub(super) async fn retry_on_worker_loss(observer: &Client, task_run_id: Uuid) {
    let options = r#"{"retry_policy":{"max_retries":2,"intervals_micros":[2000000],"backoff_strategy":"exponential","jitter_percent":0,"max_delay_micros":60000000,"retry_for":["ATTEMPT_LOST_WITH_WORKER"]}}"#;
    let _written = observer
        .execute(
            "INSERT INTO perennial.perennial_task_options (options_id, options_digest, options) \
             VALUES ($1, md5($2)::uuid, convert_to($2, 'UTF8')) ON CONFLICT DO NOTHING",
            &[&RETRY_ON_WORKER_LOSS_OPTIONS_ID, &options],
        )
        .await
        .expect("store the retry options");
    let pointed = observer
        .execute(
            "UPDATE perennial.perennial_task_runs SET options_id = $1 WHERE id = $2",
            &[&RETRY_ON_WORKER_LOSS_OPTIONS_ID, &task_run_id],
        )
        .await
        .expect("point the task run at the retry options");
    assert_eq!(pointed, 1);
}

/// The state of the entry of `task_run_id`, or `None` when it has none.
pub(super) async fn entry_state(observer: &Client, task_run_id: Uuid) -> Option<i16> {
    observer
        .query_opt(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read the entry")
        .map(|row| row.get(0))
}

/// The facts of one task run end that the races assert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EndRow {
    pub(super) outcome: i16,
    pub(super) ended_by: i16,
    pub(super) ended_how: Option<i16>,
    pub(super) error_code: Option<String>,
    pub(super) result_stored: bool,
}

/// The end of `task_run_id`; panics when it has none.
pub(super) async fn end_row(observer: &Client, task_run_id: Uuid) -> EndRow {
    let row = observer
        .query_one(
            "SELECT e.outcome, e.ended_by, e.ended_how, c.code, e.result IS NOT NULL \
             FROM perennial.perennial_task_run_ends e \
             LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .unwrap_or_else(|error| panic!("read the end of {task_run_id}: {error}"));
    EndRow {
        outcome: row.get(0),
        ended_by: row.get(1),
        ended_how: row.get(2),
        error_code: row.get(3),
        result_stored: row.get(4),
    }
}

/// The rows of the limit's keys: places with a holder, waiters, keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeyRows {
    pub(super) places_held: i64,
    pub(super) waiters: i64,
    pub(super) keys: i64,
}

/// The rows of every key of [`LIMIT`].
pub(super) async fn key_rows(observer: &Client) -> KeyRows {
    let limit = "(SELECT run_limit_id FROM perennial.perennial_run_limits WHERE name = $1)";
    let places_held = count(
        observer,
        &format!(
            "SELECT count(*) FROM perennial.perennial_run_limit_places \
             WHERE run_limit_id = {limit} AND holder_id IS NOT NULL"
        ),
        &[&LIMIT],
    )
    .await;
    let waiters = count(
        observer,
        &format!(
            "SELECT count(*) FROM perennial.perennial_run_limit_waiters WHERE run_limit_id = {limit}"
        ),
        &[&LIMIT],
    )
    .await;
    let keys = count(
        observer,
        &format!(
            "SELECT count(*) FROM perennial.perennial_run_limit_keys WHERE run_limit_id = {limit}"
        ),
        &[&LIMIT],
    )
    .await;
    KeyRows {
        places_held,
        waiters,
        keys,
    }
}

/// The holder of the place of [`LIMIT`], or `None` when no place is held.
pub(super) async fn place_holder(observer: &Client) -> Option<Uuid> {
    observer
        .query_opt(
            "SELECT p.holder_id FROM perennial.perennial_run_limit_places p \
             JOIN perennial.perennial_run_limits l ON l.run_limit_id = p.run_limit_id \
             WHERE l.name = $1 AND p.holder_id IS NOT NULL",
            &[&LIMIT],
        )
        .await
        .expect("read the place holder")
        .map(|row| row.get(0))
}
