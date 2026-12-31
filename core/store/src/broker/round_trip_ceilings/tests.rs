//! Statement-counting tests: one per path of the signed table. Each warms
//! the pool first (a first use of a connection prepares its statements), then
//! counts the statements that one call sends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::test_support::registries::registration_of;
use crate::test_support::round_trip_ceilings::{counted, counted_named, send_item, within, LOG};

use std::time::Duration;

use super::{
    BEGIN_PLAIN, CLAIM_ONE_CAPPED_POOL, CLAIM_UNCAPPED, END_BATCH_ONE_ITEM, INPUT_READ_PLAIN,
    SEND_BY_TRANSACTION_KEYED, SEND_BY_TRANSACTION_UNKEYED,
};
use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, read_task_run_inputs, BeginAttemptItem,
    ClaimAttemptsRequest, ClaimRouteInput, ClaimedAttempt, SkippedTaskNameIds, TaskRunInputKey,
};

use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::owed_notices::PumpPool;

use crate::broker::registries::WorkerRegistration;
use crate::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};

use crate::history::enqueue::TaskSendItem;

use crate::test_support::task_send_fixture::TaskSendFixture;

use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{AttemptEndedBy, SeatEndCode};

use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::CodecRoot;

async fn route_of(fx: &TaskSendFixture, queue: &str, priority: i16) -> ClaimRouteInput {
    let client = crate::test_support::connect(fx.pool.url()).await;
    let queue_id = fx.ids.queues[queue];
    let route_id: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&queue_id],
        )
        .await
        .expect("the route of the queue")
        .get(0);
    ClaimRouteInput {
        route_id,
        queue_id,
        queue_priority: priority,
        execution_mode: ExecutionMode::Isolated,
    }
}

fn claim_one(registration: WorkerRegistration, route: ClaimRouteInput) -> ClaimAttemptsRequest {
    ClaimAttemptsRequest {
        registration,
        routes: vec![route],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    }
}

async fn claim_one_of(fx: &TaskSendFixture, route: ClaimRouteInput) -> ClaimedAttempt {
    let registration = registration_of(&fx.core, fx.ids.worker_id).await;
    let claimed = claim_attempts(&fx.core, LOG, &claim_one(registration, route))
        .await
        .expect("claim");
    claimed.claimed.into_iter().next().expect("one row due")
}

#[tokio::test]
async fn a_send_of_one_unkeyed_item_by_the_transaction_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _warm = send_item(&fx, &item).await;
    let (count, _) = counted(&fx.core, send_item(&fx, &item)).await;
    within(
        "send by transaction, one unkeyed item",
        count,
        SEND_BY_TRANSACTION_UNKEYED,
    );
}

#[tokio::test]
async fn a_send_of_one_keyed_item_by_the_transaction_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let keyed = |key: &str| {
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.once = Some(SendOnce::new(key, 3600).expect("a key"));
        item
    };
    let _warm = send_item(&fx, &keyed("warm")).await;
    let (count, _) = counted(&fx.core, send_item(&fx, &keyed("measured"))).await;
    within(
        "send by transaction, one keyed item",
        count,
        SEND_BY_TRANSACTION_KEYED,
    );
}

#[tokio::test]
async fn an_uncapped_claim_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _warm_a = send_item(&fx, &item).await;
    let _warm_b = claim_one_of(&fx, route).await;
    let _due = send_item(&fx, &item).await;
    let registration = registration_of(&fx.core, fx.ids.worker_id).await;
    let (count, claimed) = counted(
        &fx.core,
        claim_attempts(&fx.core, LOG, &claim_one(registration, route)),
    )
    .await;
    assert_eq!(claimed.expect("claim").claimed.len(), 1);
    within("claim, uncapped", count, CLAIM_UNCAPPED);
}

#[tokio::test]
async fn a_claim_on_one_capped_pool_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "capped", 30).await;
    let item = TaskSendItem::new("capped_task", fx.period_14d_class, b"{}".to_vec());
    let _warm_a = send_item(&fx, &item).await;
    let _warm_b = claim_one_of(&fx, route).await;
    let _due = send_item(&fx, &item).await;
    let registration = registration_of(&fx.core, fx.ids.worker_id).await;
    let (count, claimed) = counted(
        &fx.core,
        claim_attempts(&fx.core, LOG, &claim_one(registration, route)),
    )
    .await;
    assert_eq!(claimed.expect("claim").claimed.len(), 1);
    within("claim, one capped pool", count, CLAIM_ONE_CAPPED_POOL);
}

/// A plain attempt that is claimed, with the pool warm for the next call.
async fn claimed_plain_attempt(fx: &TaskSendFixture) -> ClaimedAttempt {
    let route = route_of(fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _ = send_item(fx, &item).await;
    claim_one_of(fx, route).await
}

#[tokio::test]
async fn the_input_read_of_a_plain_attempt_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let warm = claimed_plain_attempt(&fx).await;
    let _warm = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&warm)])
        .await
        .expect("warm read");
    let attempt = claimed_plain_attempt(&fx).await;
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (count, read) = counted(&fx.core, read_task_run_inputs(&fx.core, LOG, &[key])).await;
    assert!(read.expect("read").found.contains_key(&attempt.task_run_id));
    within("input read, plain", count, INPUT_READ_PLAIN);
}

/// The input reads of one connection in a test that counts its prepares.
const INPUT_READS: usize = 5;

/// Sends, claims and reads the input of [`INPUT_READS`] plain attempts, one
/// after the other, with the reads on `reader`. The id of each run is of the
/// clock of the database, which the test moves: so the run is in the leaf of
/// that clock.
async fn read_plain_inputs_on(fx: &TaskSendFixture, reader: &CorePool) {
    for _ in 0..INPUT_READS {
        let route = route_of(fx, "default", 50).await;
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let sent = send_item(fx, &item).await;
        let attempt = claim_one_of(fx, route).await;
        assert_eq!(attempt.task_run_id, sent);
        let read = read_task_run_inputs(reader, LOG, &[TaskRunInputKey::of_claimed(&attempt)])
            .await
            .expect("read");
        assert!(read.found.contains_key(&attempt.task_run_id));
    }
}

/// The input read names the leaf of its task runs, and a connection holds it
/// prepared for the leaf. The reads of five jobs on one leaf send one Parse:
/// the first one, as a round trip of its own. The first read on the leaf of
/// the next day sends one more. A count of Parse messages: an automatic
/// ANALYZE makes a session plan again, and it sends no Parse.
#[tokio::test]
async fn the_input_read_is_prepared_once_for_a_connection_and_a_leaf() {
    let fx = TaskSendFixture::new().await;
    let one_connection = crate::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 1);

    read_plain_inputs_on(&fx, &one_connection).await;
    assert_eq!(one_connection.leaf_statements_prepared(), 1);

    let _next_day = fx.advance_clock(Duration::from_secs(24 * 60 * 60)).await;
    fx.ensure_coverage_now().await;
    read_plain_inputs_on(&fx, &one_connection).await;
    assert_eq!(one_connection.leaf_statements_prepared(), 2);

    one_connection.close();
}

#[tokio::test]
async fn the_begin_of_a_plain_attempt_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    for _ in 0..2 {
        let warm = claimed_plain_attempt(&fx).await;
        let read = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&warm)])
            .await
            .expect("read");
        let scope = read.found[&warm.task_run_id].deadline_scope;
        let _begun = begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&warm, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
    }
    let attempt = claimed_plain_attempt(&fx).await;
    let read = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&attempt)])
        .await
        .expect("read");
    let scope = read.found[&attempt.task_run_id].deadline_scope;
    let item = BeginAttemptItem::from_claimed(&attempt, scope);
    let (count, begun) = counted(
        &fx.core,
        begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[item],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    within("begin, plain", count, BEGIN_PLAIN);
}

#[tokio::test]
async fn the_end_batch_of_one_item_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let mut counts = Vec::new();
    for _ in 0..2 {
        let attempt = claimed_plain_attempt(&fx).await;
        let read = read_task_run_inputs(&fx.core, LOG, &[TaskRunInputKey::of_claimed(&attempt)])
            .await
            .expect("read");
        let scope = read.found[&attempt.task_run_id].deadline_scope;
        let _begun = begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&attempt, scope)],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin");
        let item = EndTaskRunItem {
            task_run_id: attempt.task_run_id,
            retention_class_id: attempt.retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(AttemptFence {
                task_run_id: attempt.task_run_id,
                claim_generation: attempt.claim_generation,
                worker_id: fx.ids.worker_id,
                attempt: attempt.attempt,
            }),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key: crate::broker::terminalization::RunKey::NoKey,
            codec_root: Some(CodecRoot::task_run(attempt.task_run_id)),
            kind: EndTaskRunKind::Completed {
                result: Some(
                    perennial_core_model::core::value_codec::PlainStoredValue::of_plain(b"{}"),
                ),
            },
        };
        let (count, ended) = counted(
            &fx.core,
            end_task_run_batch(
                &fx.core,
                LOG,
                None,
                &[item],
                EndBatchOptions::default(),
                None,
            ),
        )
        .await;
        assert_eq!(ended.expect("end").results.len(), 1);
        counts.push(count);
    }
    within("end batch, one item", counts[1], END_BATCH_ONE_ITEM);
}

/// A batch with no workflow step reads no workflow run and locks none: the
/// claim and the begin of plain attempts run no statement that names a
/// workflow run.
#[tokio::test]
async fn a_batch_with_no_workflow_step_runs_no_workflow_lock_and_no_workflow_state_read() {
    let fx = TaskSendFixture::new().await;
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let _ = send_item(&fx, &item).await;
    let registration = registration_of(&fx.core, fx.ids.worker_id).await;
    let (_, claim_names, claimed) = counted_named(
        &fx.core,
        claim_attempts(&fx.core, LOG, &claim_one(registration, route)),
    )
    .await;
    let attempt = claimed
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("one due");
    let key = TaskRunInputKey::of_claimed(&attempt);
    let (_, input_names, read) =
        counted_named(&fx.core, read_task_run_inputs(&fx.core, LOG, &[key])).await;
    let scope = read.expect("read").found[&attempt.task_run_id].deadline_scope;
    let (_, begin_names, begun) = counted_named(
        &fx.core,
        begin_attempt_batch(
            &fx.core,
            LOG,
            fx.ids.worker_id,
            &[BeginAttemptItem::from_claimed(&attempt, scope)],
            NoticeDrain::LeaveInOutbox,
        ),
    )
    .await;
    assert_eq!(begun.expect("begin").outcomes.len(), 1);
    let workflow_statements: Vec<&String> = claim_names
        .iter()
        .chain(&input_names)
        .chain(&begin_names)
        .filter(|name| name.contains("workflow"))
        .collect();
    assert!(
        workflow_statements.is_empty(),
        "a batch with no step ran {workflow_statements:?}"
    );
}

/// The statement of an autocommit claim sets `synchronous_commit = off` for
/// its own implicit commit: a trigger that fires at the commit reads `off`.
#[tokio::test]
async fn an_autocommit_claim_commits_with_synchronous_commit_off() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "CREATE TABLE public.commit_setting_log (setting text NOT NULL); \
             CREATE FUNCTION public.note_commit_setting() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 INSERT INTO public.commit_setting_log VALUES (current_setting('synchronous_commit')); \
                 RETURN NULL; \
             END $$; \
             CREATE CONSTRAINT TRIGGER note_commit_setting AFTER UPDATE ON perennial.perennial_attempt_queue \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.note_commit_setting();",
        )
        .await
        .expect("install the commit probe");
    let route = route_of(&fx, "default", 50).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let plain_id = send_item(&fx, &item).await;
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET priority = priority WHERE task_run_id = $1",
            &[&plain_id],
        )
        .await
        .expect("an update that is not a claim");
    let before_claim: Vec<String> = commit_settings(&client).await;
    assert_eq!(
        before_claim,
        vec!["on".to_owned()],
        "the control commits on"
    );
    let registration = registration_of(&fx.core, fx.ids.worker_id).await;
    let claimed = claim_attempts(&fx.core, LOG, &claim_one(registration, route))
        .await
        .expect("claim");
    assert_eq!(claimed.claimed.len(), 1);
    let after_claim = commit_settings(&client).await;
    assert_eq!(
        after_claim,
        vec!["on".to_owned(), "off".to_owned()],
        "the claim commits off"
    );
}

async fn commit_settings(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(
            "SELECT setting FROM public.commit_setting_log ORDER BY ctid",
            &[],
        )
        .await
        .expect("read the log")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A cached list of the classes of a family that lacks the class of a run
/// does not hide the run: the read lists the family again before it calls the
/// run absent. The pool of the read is a pool of its own, so that its cache
/// holds only the class that the test puts in it.
#[tokio::test]
async fn a_run_of_a_class_that_the_cached_list_lacks_is_found_after_the_family_is_listed_again() {
    let fx = TaskSendFixture::new().await;
    let item = TaskSendItem::new("plain_task", fx.period_30d_class, b"{}".to_vec());
    let run = send_item(&fx, &item).await;
    let _ = fx.end_task_run_completed(run, fx.period_30d_class).await;
    let reading_pool = crate::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 2);
    let other_class = perennial_core_db::db::retention_class_cache::CachedClass {
        family: perennial_core_model::core::declarations::RetentionFamily::Task,
        meta: perennial_core_db::db::retention_class_cache::RetentionClassMeta::Period {
            leaf_days: 1,
        },
    };
    reading_pool.retention_class_cache().remember_family(
        perennial_core_model::core::declarations::RetentionFamily::Task,
        &[(fx.period_14d_class, other_class)],
    );
    let read =
        crate::broker::history_reads::read_task_run_end(&reading_pool, LOG, run, None, None, None)
            .await
            .expect("read");
    assert!(matches!(
        read,
        crate::history::reads::TaskReadOutcome::Found(crate::history::reads::TaskEndRead::Ended(_))
    ));
    reading_pool.close();
}
