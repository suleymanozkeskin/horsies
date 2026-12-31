//! Live PostgreSQL tests of a claimed task run whose stored record cannot be
//! read: each claim counts one failed begin, and the run ends at its
//! `max_attempts`. A release for another cause does not count.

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
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    run_claim_and_begin_pass, BeginRoom, BegunForChild, ClaimPassEnd, ClaimPassOutcome,
    ClaimPassScope, RegisteredTaskBodies,
};
use crate::worker::held_claims::HeldClaims;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_store::broker::claims::{
    ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::migrations::expected_schema_version;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::broken_rows::{change_one_row, lift_checks};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::task_send_fixture::{TaskSendFixture, RETRYING_TASK};
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

pub(super) const PLAIN_TASK: &str = "plain_task";
const UNREADABLE: &str = "TASK_RUN_RECORD_UNREADABLE";

/// A codec whose key service is away: each decode panics.
struct KeyServiceAway;

impl ValueCodec for KeyServiceAway {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        panic!("the key service is away")
    }
}

/// Sends one run of `item` by an app that sends with `config`.
pub(super) async fn sent(
    fx: &TaskSendFixture,
    item: &TaskSendItem,
    config: &PrepareSendConfig<'_>,
) -> Uuid {
    let prepared = prepare_task_send(item, config).expect("a valid send");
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
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other @ SendItemOutcome::Replayed { .. } => panic!("expected a sent run, got {other:?}"),
    }
}

/// Sends one run of `task`: three attempts for [`RETRYING_TASK`], one for any
/// other task.
pub(super) async fn sent_run(fx: &TaskSendFixture, task: &str) -> Uuid {
    let mut item = TaskSendItem::new(task, fx.period_14d_class, b"{}".to_vec());
    if task == RETRYING_TASK {
        item.max_attempts = 3;
    }
    sent(fx, &item, &PrepareSendConfig::default()).await
}

/// One claim pass over the queues of [`PLAIN_TASK`] and [`RETRYING_TASK`] by a
/// worker that has both bodies and the value codec `codec`.
pub(super) async fn pass_of(
    fx: &TaskSendFixture,
    codec: Option<&dyn ValueCodec>,
) -> ClaimPassOutcome {
    pass_with_room(fx, codec, BeginRoom::unbounded()).await
}

/// As [`pass_of`], by a worker whose seats give `begin_room`.
pub(super) async fn pass_with_room(
    fx: &TaskSendFixture,
    codec: Option<&dyn ValueCodec>,
    begin_room: BeginRoom,
) -> ClaimPassOutcome {
    let routes = ["default", "secondary"]
        .into_iter()
        .map(|queue| {
            let queue_id = fx.ids.queues[queue];
            ClaimRouteInput {
                route_id: fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)],
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }
        })
        .collect();
    let request = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes,
        limit: ClaimLimit::from_constant(16),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let bodies = RegisteredTaskBodies::from_ids(
        [PLAIN_TASK, RETRYING_TASK]
            .into_iter()
            .map(|task| (fx.ids.task_names[task], ExecutionMode::Isolated)),
    );
    run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &request,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec,
            begin_room,
            held_claims: &HeldClaims::default(),
        },
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("the claim pass")
}

/// The queue entry of `run`: its state, its attempt and its count of failed
/// begins. `None`: the run has none.
pub(super) async fn entry_of(client: &Client, run: Uuid) -> Option<(i16, i16, i16)> {
    client
        .query_opt(
            "SELECT state, attempt, failed_begins FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the entry")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

/// Makes the waiting attempt of `run` due now.
pub(super) async fn due_now(client: &Client, run: Uuid) {
    let change = "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() \
                  WHERE task_run_id = $1 AND state = 1";
    change_one_row(client, change, &[&run]).await;
}

/// The end row of `run`: its outcome, its ender, its code, its message and
/// whether it names an attempt.
pub(super) async fn end_of(client: &Client, run: Uuid) -> (i16, i16, String, String, bool) {
    let row = client
        .query_one(
            "SELECT e.outcome, e.ended_by, ec.code, e.error_message, e.final_attempt IS NOT NULL \
             FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1",
            &[&run],
        )
        .await
        .expect("the run ended");
    (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
}

/// Asserts that `run` ended failed for its unreadable record, with no attempt
/// and a message that names `part`.
async fn assert_ended_unreadable(client: &Client, run: Uuid, part: &str) {
    let (outcome, ended_by, code, message, names_an_attempt) = end_of(client, run).await;
    assert_eq!((outcome, ended_by, code.as_str()), (2, 9, UNREADABLE));
    assert!(message.contains(part), "{message}");
    assert!(!names_an_attempt);
    assert_eq!(entry_of(client, run).await, None);
}

/// The runs that `pass` began.
pub(super) fn begun(pass: &ClaimPassOutcome) -> Vec<Uuid> {
    pass.ready_to_dispatch
        .iter()
        .map(|begun| begun.attempt.task_run_id)
        .collect()
}

/// A run with three attempts whose stored record is broken by `change` waits
/// again after the first and the second failed begin, and ends at the third one.
/// `part` names the broken part. The run that each pass claims with it begins.
async fn assert_ends_after_three_failed_begins(
    fx: &TaskSendFixture,
    client: &Client,
    change: &str,
    part: &str,
) {
    let broken = sent_run(fx, RETRYING_TASK).await;
    change_one_row(client, change, &[&broken]).await;
    for failed in 1..=3_i16 {
        let good = sent_run(fx, PLAIN_TASK).await;

        let pass = pass_of(fx, None).await;

        assert_eq!(begun(&pass), vec![good], "{part}");
        assert_eq!(pass.unreadable_task_run_ids, vec![broken], "{part}");
        assert!(pass.unbegun.is_empty(), "{part}");
        assert_eq!(pass.end, ClaimPassEnd::Complete, "{part}");
        match failed {
            1 | 2 => {
                assert_eq!(
                    pass.released,
                    vec![ClaimReleaseReason::RecordUnreadable],
                    "{part}"
                );
                assert_eq!(
                    entry_of(client, broken).await,
                    Some((1, 1, failed)),
                    "{part}"
                );
                due_now(client, broken).await;
            }
            _ => assert_ended_unreadable(client, broken, part).await,
        }
    }
}

#[tokio::test]
async fn a_run_with_a_broken_part_of_its_record_ends_after_its_attempts() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    lift_checks(
        &client,
        "perennial_task_runs",
        &["perennial_task_runs_rerun_pair"],
    )
    .await;
    for (change, part) in [
        (
            "UPDATE perennial.perennial_task_runs SET input = ''::bytea WHERE id = $1",
            "a stored value of its input has no bytes",
        ),
        (
            "UPDATE perennial.perennial_task_runs SET input = '\\x077b7d'::bytea WHERE id = $1",
            "a stored value of its input has the header of no known form",
        ),
        (
            "UPDATE perennial.perennial_task_runs SET options_id = 2147483647 WHERE id = $1",
            "the options 2147483647 of task run",
        ),
        (
            "UPDATE perennial.perennial_task_runs SET rerun_epoch = 0 WHERE id = $1",
            "rerun epoch",
        ),
    ] {
        assert_ends_after_three_failed_begins(&fx, &client, change, part).await;
    }
}

/// No read gives the `max_attempts` of a run with no row, so the run has one
/// attempt. Its end finds the idempotency key of the run by the run.
#[tokio::test]
async fn a_run_with_no_row_ends_at_its_first_claim_and_its_key_ends_with_it() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let mut item = TaskSendItem::new(RETRYING_TASK, fx.period_14d_class, b"{}".to_vec());
    item.once = Some(SendOnce::new("the-key-of-a-lost-row", 600).expect("a valid key"));
    let lost = sent(&fx, &item, &PrepareSendConfig::default()).await;
    let delete = "DELETE FROM perennial.perennial_task_runs WHERE id = $1";
    change_one_row(&client, delete, &[&lost]).await;

    let pass = pass_of(&fx, None).await;

    assert_eq!(pass.unreadable_task_run_ids, vec![lost]);
    assert!(pass.released.is_empty(), "an ended run is not released");
    assert_eq!(pass.settled_without_dispatch, 1);
    assert_ended_unreadable(&client, lost, "has no row in perennial_task_runs").await;
    let key = client
        .query_one(
            "SELECT state, end_kind FROM perennial.perennial_idempotency_keys WHERE subject_id = $1",
            &[&lost],
        )
        .await
        .expect("the key of the run");
    assert_eq!((key.get::<_, i16>(0), key.get::<_, i16>(1)), (2, 2));
}

/// The key service of the codec can come back, so a run whose input the codec
/// does not decode waits again with no count, also a run of one attempt.
#[tokio::test]
async fn a_codec_failure_counts_no_failed_begin() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let codec = KeyServiceAway;
    let config = PrepareSendConfig {
        codec: Some(&codec),
        ..PrepareSendConfig::default()
    };
    let item = TaskSendItem::new(PLAIN_TASK, fx.period_14d_class, b"{}".to_vec());
    let encoded = sent(&fx, &item, &config).await;

    // The codec panics, and then the worker has no codec.
    for worker_codec in [Some(&codec as &dyn ValueCodec), None] {
        let pass = pass_of(&fx, worker_codec).await;

        assert_eq!(pass.codec_refused_task_run_ids, vec![encoded]);
        assert!(pass.unreadable_task_run_ids.is_empty());
        assert_eq!(entry_of(&client, encoded).await, Some((1, 1, 0)));
        due_now(&client, encoded).await;
    }
}

/// The count belongs to the run: a begin that works keeps it, and the entry of
/// the retry carries it.
#[tokio::test]
async fn a_begin_that_works_keeps_the_count_and_the_retry_carries_it() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let run = sent_run(&fx, RETRYING_TASK).await;
    let options_id: i32 = client
        .query_one(
            "SELECT options_id FROM perennial.perennial_task_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the row of the run")
        .get(0);
    let set_options = "UPDATE perennial.perennial_task_runs SET options_id = $2 WHERE id = $1";
    change_one_row(&client, set_options, &[&run, &i32::MAX]).await;
    let _failed = pass_of(&fx, None).await;
    assert_eq!(entry_of(&client, run).await, Some((1, 1, 1)));
    change_one_row(&client, set_options, &[&run, &options_id]).await;
    due_now(&client, run).await;

    let pass = pass_of(&fx, None).await;

    let [BegunForChild { attempt, .. }] = pass.ready_to_dispatch.as_slice() else {
        panic!("the run begins: {:?}", pass.end);
    };
    assert_eq!(entry_of(&client, run).await, Some((3, 1, 1)));
    let next: Option<i16> = client
        .query_one(
            "SELECT next_attempt FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 1::smallint, \
                 p_outcome => 2::smallint, p_worker_id => $3, p_claim_generation => $4, \
                 p_attempt => 1::smallint, p_ended_how => 19::smallint, \
                 p_error_code => 'DECLARED_FAILURE', p_retry => true, \
                 p_retry_delay => interval '1 second')",
            &[
                &run,
                &attempt.retention_class_id,
                &attempt.worker_id,
                &attempt.claim_generation,
            ],
        )
        .await
        .expect("the end of attempt 1")
        .get(0);
    assert_eq!(next, Some(2));
    assert_eq!(entry_of(&client, run).await, Some((1, 2, 1)));
}

/// A newer build that shares the database can write a form that this build does
/// not know, for example a value with a new header. So on a database of a newer
/// schema version a failed read counts nothing, and the run waits for a worker of
/// the newer build. At the schema version of this build the same runs end.
#[tokio::test]
async fn a_worker_counts_no_failed_begin_on_a_database_of_a_newer_schema_version() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let store_input = "UPDATE perennial.perennial_task_runs SET input = $2 WHERE id = $1";
    let mut runs: Vec<(Uuid, &str)> = Vec::new();
    for (input, part) in [
        (vec![0x07_u8, b'{', b'}'], "has the header of no known form"),
        (Vec::new(), "has no bytes"),
    ] {
        let run = sent_run(&fx, PLAIN_TASK).await;
        change_one_row(&client, store_input, &[&run, &input]).await;
        runs.push((run, part));
    }
    let newer = expected_schema_version() + 1;
    let record = "INSERT INTO perennial.perennial_migrations \
                      (version, description, installed_on, checksum, execution_time, \
                       min_compatible_version) \
                  VALUES ($1, 'a later version', now(), '\\x00'::bytea, 0, 1)";
    change_one_row(&client, record, &[&newer]).await;

    let pass = pass_of(&fx, None).await;

    assert_eq!(pass.claimed_count, runs.len());
    assert!(pass.unreadable_task_run_ids.is_empty());
    for (run, part) in &runs {
        assert_eq!(entry_of(&client, *run).await, Some((1, 1, 0)), "{part}");
        due_now(&client, *run).await;
    }

    let forget = "DELETE FROM perennial.perennial_migrations WHERE version = $1";
    change_one_row(&client, forget, &[&newer]).await;

    let pass = pass_of(&fx, None).await;

    assert_eq!(pass.unreadable_task_run_ids.len(), runs.len());
    for (run, part) in runs {
        assert_ended_unreadable(&client, run, part).await;
    }
}
