//! Live PostgreSQL tests of a claimed attempt that needs a partition which the
//! database does not have. The cause is not of the run: its claim goes back with
//! nothing counted, the log names the partition, and the run begins once the
//! partition is there again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::refused_begin_tests::release;
use super::unreadable_record_tests::{
    begun, entry_of, pass_of, pass_with_room, sent, sent_run, PLAIN_TASK,
};
use super::{due_after_a_failure, route_begin_outcome, BeginRoom, ClaimPassOutcome, ReadyForBegin};
use perennial_core_store::broker::claims::{BeginAttemptOutcome, ReleaseDue};
use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::LogCapture;
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

/// The table name that a partition has while a test takes it away.
const SET_ASIDE: &str = "partition_set_aside";

/// Sends one run of [`PLAIN_TASK`] in the retention class `class`.
async fn sent_in_class(fx: &TaskSendFixture, class: i16) -> Uuid {
    let item = TaskSendItem::new(PLAIN_TASK, class, b"{}".to_vec());
    sent(fx, &item, &PrepareSendConfig::default()).await
}

/// The partition of `perennial_task_runs` that holds the run `run` of `class`.
async fn partition_of(client: &Client, class: i16, run: Uuid) -> String {
    client
        .query_one(
            "SELECT perennial.perennial_task_fact_leaf_name('perennial_task_runs', $1, $2)",
            &[&class, &run],
        )
        .await
        .expect("the name of the partition")
        .get(0)
}

/// Gives the table `from` the name `to`: no statement finds it by its own name.
async fn rename(client: &Client, from: &str, to: &str) {
    client
        .batch_execute(&format!("ALTER TABLE perennial.{from} RENAME TO {to}"))
        .await
        .expect("rename the partition");
}

/// The claims that `pass` gives back: the run, the cause and when it is due again.
fn given_back(pass: &ClaimPassOutcome) -> Vec<(Uuid, ClaimReleaseReason, ReleaseDue)> {
    pass.unbegun
        .iter()
        .map(|claim| (claim.claimed.task_run_id, claim.reason, claim.due))
        .collect()
}

/// Two runs of one missing partition and a run of another one in one pass: the third
/// begins, the two go back after the release delay with no failed begin counted, and
/// one line names the partition, their count and the first of them. After the partition
/// is there again, the same runs begin.
#[tokio::test]
async fn a_run_whose_partition_is_missing_goes_back_and_begins_when_the_partition_is_there() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let waiting = [
        sent_run(&fx, PLAIN_TASK).await,
        sent_run(&fx, PLAIN_TASK).await,
    ];
    let healthy = sent_in_class(&fx, fx.period_30d_class).await;
    let partition = partition_of(&client, fx.period_14d_class, waiting[0]).await;
    rename(&client, &partition, SET_ASIDE).await;
    let capture = LogCapture::new();
    let guard = capture.set_default();

    let pass = pass_of(&fx, None).await;

    drop(guard);
    assert_eq!(begun(&pass), vec![healthy]);
    let due = due_after_a_failure(Duration::ZERO);
    let mut back = given_back(&pass);
    back.sort_unstable_by_key(|(run, _, _)| *run);
    let mut expected = waiting.map(|run| (run, ClaimReleaseReason::PartitionMissing, due));
    expected.sort_unstable_by_key(|(run, _, _)| *run);
    assert_eq!(back, expected);
    let lines = capture.lines_starting(
        tracing::Level::WARN,
        &format!(
            "the partition perennial.{partition} is missing, and 2 claimed attempt(s) need it"
        ),
    );
    assert_eq!(lines.len(), 1, "{:?}", capture.events());
    assert_eq!(lines[0].field("partition"), Some(partition.as_str()));
    let named = lines[0].field("task_run_id").expect("the line names a run");
    assert!(waiting.iter().any(|run| run.to_string() == named));

    rename(&client, SET_ASIDE, &partition).await;
    for run in waiting {
        release(&fx, run).await;
        let (_state, _attempt, failed_begins) =
            entry_of(&client, run).await.expect("the run waits");
        assert_eq!(failed_begins, 0);
    }
    let mut again = begun(&pass_of(&fx, None).await);
    again.sort_unstable();
    let mut both = waiting.to_vec();
    both.sort_unstable();
    assert_eq!(again, both, "the same runs begin");
}

/// The begin itself finds the partition missing (its end cannot be written there): the
/// claim goes back in the same way as after the read of the task run.
#[tokio::test]
async fn a_begin_that_finds_a_partition_missing_gives_the_claim_back() {
    let fx = TaskSendFixture::new().await;
    let run = sent_run(&fx, PLAIN_TASK).await;
    let no_seat = BeginRoom::for_direct_modes(0, 0, 0);
    let mut claimed = pass_with_room(&fx, None, no_seat).await.claimed_ahead;
    let attempt = claimed.pop().expect("the run is claimed and not begun");
    let item = ReadyForBegin {
        read: attempt.read,
        decoded_input: Some(attempt.input),
    };
    let leaf_name = "perennial_task_run_ends_c1".to_owned();
    let mut outcome = ClaimPassOutcome::default();

    let begin = BeginAttemptOutcome::MissingLeaf {
        leaf_name: leaf_name.clone(),
    };
    route_begin_outcome(fx.ids.worker_id, item, &begin, &mut outcome);

    let due = due_after_a_failure(Duration::ZERO);
    let expected = vec![(run, ClaimReleaseReason::PartitionMissing, due)];
    assert_eq!(given_back(&outcome), expected);
    assert_eq!(outcome.reconciled_without_dispatch, 1);
    let missing = &outcome.missing_partitions[&leaf_name];
    assert_eq!((missing.attempts, missing.first_task_run_id), (1, run));
}
