//! Tests of many first sends of one new key at once: one task run is
//! written, and every other send replays it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::enqueue::{prepare_task_send, OptionSource, PrepareSendConfig, TaskSendItem};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::task::SendOnce;

/// How many sends of one key run at once.
const CONCURRENT_SENDS: usize = 64;

/// The pool connections that the concurrent sends share.
const CONCURRENT_CONNECTIONS: u32 = 16;

/// The priority of the first command of a race.
const PRIORITY: i16 = 50;

/// The priority of the other command of a race.
const OTHER_PRIORITY: i16 = 70;

/// One send of a race: its priority and what it answered.
struct RaceOutcome {
    priority: i16,
    answer: Result<SendItemOutcome, SendTaskError>,
}

/// Sends `CONCURRENT_SENDS` commands of one key at once; the priority of
/// each is `priority_of(index)`, so a command differs from another by its
/// request digest.
async fn race_under_key(
    fx: &TaskSendFixture,
    key: &'static str,
    priority_of: fn(usize) -> i16,
) -> Vec<RaceOutcome> {
    let pool = Arc::new(session_core_pool_for_test_url(
        fx.pool.url(),
        CONCURRENT_CONNECTIONS,
    ));
    let class = fx.period_14d_class;
    let mut sends = tokio::task::JoinSet::new();
    for index in 0..CONCURRENT_SENDS {
        let pool = Arc::clone(&pool);
        let priority = priority_of(index);
        sends.spawn(async move {
            let mut item = TaskSendItem::new("plain_task", class, b"{}".to_vec());
            item.priority = priority;
            item.priority_source = OptionSource::Caller;
            item.once = Some(SendOnce::new(key, 3600).expect("a key of 1 to 255 bytes"));
            let prepared =
                prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
            let answer = send_task(
                &pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .map(|sent| sent.item);
            RaceOutcome { priority, answer }
        });
    }
    let mut outcomes = Vec::with_capacity(CONCURRENT_SENDS);
    while let Some(joined) = sends.join_next().await {
        outcomes.push(joined.expect("join a concurrent send"));
    }
    pool.close();
    outcomes
}

/// The one run that a send wrote; fails when the count is not one.
fn the_written_run(outcomes: &[RaceOutcome]) -> (Uuid, i16) {
    let written: Vec<(Uuid, i16)> = outcomes
        .iter()
        .filter_map(|outcome| match &outcome.answer {
            Ok(SendItemOutcome::Sent { task_run_id, .. }) => Some((*task_run_id, outcome.priority)),
            Ok(SendItemOutcome::Replayed { .. }) | Err(_) => None,
        })
        .collect();
    assert_eq!(written.len(), 1, "exactly one send writes the run");
    written[0]
}

async fn task_run_count(fx: &TaskSendFixture) -> i64 {
    sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
        .fetch_one(&fx.pool)
        .await
        .expect("count the task runs")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_first_sends_of_one_new_key_write_one_run_and_replay_the_rest() {
    let fx = TaskSendFixture::new().await;
    let outcomes = race_under_key(&fx, "first-send-race", |_| PRIORITY).await;
    let (winner, _) = the_written_run(&outcomes);
    for outcome in &outcomes {
        match &outcome.answer {
            Ok(SendItemOutcome::Sent { task_run_id, .. }) => assert_eq!(*task_run_id, winner),
            Ok(SendItemOutcome::Replayed { task_run_id, .. }) => {
                assert_eq!(*task_run_id, winner, "a replay answers the written run");
            }
            Err(error) => panic!("a send of the same command failed: {error}"),
        }
    }
    assert_eq!(task_run_count(&fx).await, 1, "one run is stored");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_sends_of_two_commands_under_one_key_are_classified_by_the_winner() {
    let fx = TaskSendFixture::new().await;
    let outcomes = race_under_key(&fx, "first-send-conflict", |index| match index % 2 {
        0 => PRIORITY,
        _ => OTHER_PRIORITY,
    })
    .await;
    let (winner, winning_priority) = the_written_run(&outcomes);
    for outcome in &outcomes {
        match &outcome.answer {
            Ok(SendItemOutcome::Sent { task_run_id, .. }) => assert_eq!(*task_run_id, winner),
            Ok(SendItemOutcome::Replayed { task_run_id, .. }) => {
                assert_eq!(*task_run_id, winner);
                assert_eq!(
                    outcome.priority, winning_priority,
                    "only the winner's own command replays it"
                );
            }
            Err(SendTaskError::KeyConflict {
                existing_task_run_id,
                ..
            }) => {
                assert_eq!(*existing_task_run_id, winner, "a conflict names the winner");
                assert_ne!(
                    outcome.priority, winning_priority,
                    "only the other command conflicts"
                );
            }
            Err(error) => panic!("a send failed with {error}"),
        }
    }
    assert_eq!(task_run_count(&fx).await, 1, "one run is stored");
}
