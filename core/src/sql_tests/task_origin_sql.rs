//! The task origin of migration 1037 (`core/migrations/1037_task_origin.sql`).
//!
//! - Each CHECK of the origin refuses its forbidden combination, on the live
//!   table and on the history table.
//! - The live run link has a foreign key to `horsies_runs` with
//!   `ON DELETE NO ACTION`; the history run link has none.
//! - The stale requeue reads the node only for `GRAPH_NODE`: a stale
//!   `CLAIMED` `RUN_ACTION` row is requeued under both evidence arms.
//! - A move to history keeps the origin and the run link, and does not wait
//!   for the run row that another session holds.
//! - A history row keeps a rerun input only on `PLAIN` and `RUN_REACTION`:
//!   an `INLINE` rerun input on `RUN_ACTION` is refused.
//! - After the whole chain and the reader publication, no function body
//!   names the old column `is_workflow_task`.

use tokio_postgres::error::SqlState;
use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{describe, BaselineDatabase};

/// The run that the linked rows of these tests name.
const RUN: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_00a1);
/// A `PLAIN` row, `PENDING` and due to expire.
const PLAIN_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
/// A `RUN_ACTION` row of [`RUN`], `PENDING` and due to expire.
const ACTION_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0002);
/// A `DURABLE_TURN` row of [`RUN`], `CLAIMED`, with no input.
const DRIVER_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0003);
/// A `RUN_ACTION` row of [`RUN`], `CLAIMED` an hour ago by [`WORKER`].
const CLAIMED_ACTION_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0004);

/// A second `RUN_ACTION` row of [`RUN`], `CLAIMED` an hour ago by [`WORKER`].
const SECOND_CLAIMED_ACTION_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0005);
/// A `RUN_ACTION` row of [`RUN`] whose insert waits for the run row.
const WAITING_ACTION_TASK: Uuid = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0006);

/// The worker of the `CLAIMED` rows.
const WORKER: &str = "origin-worker";

/// The lock wait of a session that must not wait for the run row.
const NO_WAIT_LOCK_TIMEOUT_SQL: &str = "SET lock_timeout = '200ms'";

/// Publishes the history readers: the move reads the staged readers.
const PUBLISH_READERS_SQL: &str = "SELECT outcome FROM horsies_publish_history_readers()";

/// The signature of each function of the current schema whose body names
/// the old origin column `is_workflow_task` as a whole word.
const OLD_ORIGIN_COLUMN_BODIES_SQL: &str = r"
    SELECT p.oid::regprocedure::text
    FROM pg_proc AS p
    WHERE p.pronamespace = current_schema()::regnamespace
      AND p.prosrc ~ '\mis_workflow_task\M'
    ORDER BY 1
";

/// The run of [`RUN`].
const RUN_ROW_SQL: &str = "
    INSERT INTO horsies_runs (
        id, name, status, on_error, depth, root_run_id, sent_at, created_at, updated_at, form, build_stage
    ) VALUES (
        '00000000-0000-4000-8000-0000000000a1', 'origin.run', 'ACTIVE', 'fail', 0,
        '00000000-0000-4000-8000-0000000000a1', now(), now(), now(), 'GRAPH', 'BUILT'
    )
";

/// One task row with every column named. Parameters: `$1` id, `$2` status
/// (`PENDING` or `CLAIMED`), `$3` origin, `$4` run link. A `PLAIN` row holds
/// the send fingerprint; a `DURABLE_TURN` row holds no input. A `PENDING` row
/// is due to expire; a `CLAIMED` row was claimed an hour ago by [`WORKER`]
/// and its claim ended 30 minutes ago.
const TASK_ROW_SQL: &str = "
    INSERT INTO horsies_tasks (
        id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
        created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status,
        enqueued_at, claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at,
        finalizing_by_worker_id, worker_pid, worker_hostname, worker_process_name, retry_count, max_retries,
        next_retry_at, good_until, task_origin, updated_at, retain_rerun_input, rerun_of_task_id,
        rerun_root_task_id, trace_carrier, trace_id, attempt_claims, first_claimed_at, run_id, schedule_name,
        scheduled_for
    ) VALUES (
        $1, 'origin.task', 'q_origin', 100,
        CASE WHEN $3::text = 'DURABLE_TURN' THEN NULL ELSE '{}' END,
        NULL, 'ISOLATED', 'forever', now() - interval '1 hour', now() - interval '1 hour',
        CASE WHEN $3::text = 'PLAIN' THEN 1::smallint END,
        CASE WHEN $3::text = 'PLAIN' THEN sha256('origin'::bytea) END,
        NULL, $2::varchar, now() - interval '1 hour',
        CASE WHEN $2::text = 'CLAIMED' THEN now() - interval '1 hour' END,
        CASE WHEN $2::text = 'CLAIMED' THEN 'origin-worker' END,
        CASE WHEN $2::text = 'CLAIMED' THEN now() - interval '30 minutes' END,
        NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, NULL,
        CASE WHEN $2::text = 'PENDING' THEN now() - interval '1 minute' END,
        $3::text, now() - interval '1 hour', TRUE, NULL, NULL, NULL, NULL, NULL, NULL, $4::uuid, NULL, NULL
    )
";

/// Moves every due `PENDING` row to history (the batch move).
const EXPIRE_PENDING_SQL: &str =
    "SELECT task_id FROM horsies_expire_pending_tasks(10, NULL, 'TASK_EXPIRED')";

/// Moves the locked live row `$1` to history as a claimed expiry (the single
/// move).
const EXPIRE_CLAIMED_ROW_SQL: &str = "
    SELECT horsies_move_task_to_history(t, 'EXPIRED', 'EXPIRE_CLAIMED', now(), NULL, 'TASK_EXPIRED', NULL)
    FROM horsies_tasks AS t WHERE t.id = $1 FOR UPDATE
";

/// The history rows: id, origin, run link, rerun input disposition.
const HISTORY_ROWS_SQL: &str = "
    SELECT task_id, task_origin, run_id, rerun_input_disposition::text
    FROM horsies_task_history ORDER BY task_id
";

/// The live rows: id, status, origin, run link.
const LIVE_ROWS_SQL: &str = "
    SELECT id, status::text, task_origin, run_id FROM horsies_tasks ORDER BY id
";

/// A database after the whole chain with the readers published and the run
/// of [`RUN`].
async fn database_with_a_run() -> BaselineDatabase {
    BaselineDatabase::create(&[PUBLISH_READERS_SQL, RUN_ROW_SQL]).await
}

/// Inserts the task row `id` with `status`, `origin` and `run`.
async fn insert_task(client: &Client, id: Uuid, status: &str, origin: &str, run: Option<Uuid>) {
    let _inserted = client
        .execute(TASK_ROW_SQL, &[&id, &status, &origin, &run])
        .await
        .unwrap_or_else(|error| panic!("insert the {origin} row {id}: {}", describe(&error)));
}

/// Asserts that `outcome` is a CHECK refusal on one of `constraints`.
fn assert_check_refused(
    outcome: Result<u64, tokio_postgres::Error>,
    constraints: &[&str],
    case: &str,
) {
    let error = outcome.expect_err(case);
    let database_error = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{case}: not a server error: {error}"));
    assert_eq!(
        database_error.code(),
        &SqlState::CHECK_VIOLATION,
        "{case}: {}",
        describe(&error)
    );
    let constraint = database_error.constraint().unwrap_or_default();
    assert!(
        constraints.contains(&constraint),
        "{case}: refused by {constraint}, not by one of {constraints:?}"
    );
}

/// Each CHECK of the live table refuses its forbidden combination, and a
/// whole slot pair passes. Each statement changes one row of a valid
/// `PLAIN`, `RUN_ACTION` or `DURABLE_TURN` row.
#[tokio::test]
async fn each_live_origin_check_refuses_its_forbidden_combination() {
    let database = database_with_a_run().await;
    let session = database.session().await;
    let client = session.client();
    insert_task(client, PLAIN_TASK, "PENDING", "PLAIN", None).await;
    insert_task(client, ACTION_TASK, "PENDING", "RUN_ACTION", Some(RUN)).await;
    insert_task(client, DRIVER_TASK, "CLAIMED", "DURABLE_TURN", Some(RUN)).await;
    let cases: [(&str, &str, Uuid, &str); 7] = [
        (
            "a fingerprint on a RUN_ACTION row",
            "UPDATE horsies_tasks SET command_fingerprint_version = 1, \
             command_fingerprint = sha256('x'::bytea) WHERE id = $1",
            ACTION_TASK,
            "horsies_tasks_command_fingerprint_by_origin",
        ),
        (
            "a run link on a PLAIN row",
            "UPDATE horsies_tasks SET run_id = '00000000-0000-4000-8000-0000000000a1' WHERE id = $1",
            PLAIN_TASK,
            "horsies_tasks_run_link_by_origin",
        ),
        (
            "a RUN_ACTION row with no run link",
            "UPDATE horsies_tasks SET run_id = NULL WHERE id = $1",
            ACTION_TASK,
            "horsies_tasks_run_link_by_origin",
        ),
        (
            "half a schedule slot pair",
            "UPDATE horsies_tasks SET schedule_name = 'origin.schedule' WHERE id = $1",
            PLAIN_TASK,
            "horsies_tasks_schedule_slot_pair",
        ),
        (
            "a DURABLE_TURN row with an input",
            "UPDATE horsies_tasks SET input = '{}' WHERE id = $1",
            DRIVER_TASK,
            "horsies_tasks_input_by_origin",
        ),
        (
            "a PLAIN row with no input",
            "UPDATE horsies_tasks SET input = NULL WHERE id = $1",
            PLAIN_TASK,
            "horsies_tasks_input_by_origin",
        ),
        (
            "an origin outside the closed set",
            "UPDATE horsies_tasks SET task_origin = 'WORKFLOW_TASK', run_id = NULL WHERE id = $1",
            ACTION_TASK,
            "horsies_tasks_task_origin_known",
        ),
    ];
    for (case, statement, id, constraint) in cases {
        assert_check_refused(client.execute(statement, &[&id]).await, &[constraint], case);
    }
    let whole_pair = client
        .execute(
            "UPDATE horsies_tasks SET schedule_name = 'origin.schedule', scheduled_for = now() \
             WHERE id = $1",
            &[&PLAIN_TASK],
        )
        .await
        .unwrap_or_else(|error| panic!("set a whole slot pair: {}", describe(&error)));
    assert_eq!(whole_pair, 1);
}

/// Each CHECK of the history table refuses its forbidden combination on a
/// moved `PLAIN` row (rerun input `INLINE`) or a moved `RUN_ACTION` row
/// (`NEVER_ELIGIBLE`). An old kind name is refused; `RUN_CANCEL_RUNNING`
/// with no result passes.
#[tokio::test]
async fn each_history_origin_check_refuses_its_forbidden_combination() {
    let database = database_with_a_run().await;
    let session = database.session().await;
    let client = session.client();
    insert_task(client, PLAIN_TASK, "PENDING", "PLAIN", None).await;
    insert_task(client, ACTION_TASK, "PENDING", "RUN_ACTION", Some(RUN)).await;
    let moved = client
        .query(EXPIRE_PENDING_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("move the due rows: {}", describe(&error)));
    assert_eq!(moved.len(), 2);
    let cases: [(&str, &str, Uuid, &[&str]); 6] = [
        (
            "a run link on a PLAIN history row",
            "UPDATE horsies_task_history SET run_id = '00000000-0000-4000-8000-0000000000a1' \
             WHERE task_id = $1",
            PLAIN_TASK,
            &["horsies_task_history_run_link_by_origin"],
        ),
        (
            "a RUN_ACTION history row with no run link",
            "UPDATE horsies_task_history SET run_id = NULL WHERE task_id = $1",
            ACTION_TASK,
            &["horsies_task_history_run_link_by_origin"],
        ),
        (
            "rerun input on a GRAPH_NODE history row",
            "UPDATE horsies_task_history SET task_origin = 'GRAPH_NODE' WHERE task_id = $1",
            PLAIN_TASK,
            &["horsies_task_history_rerun_input_shape"],
        ),
        (
            "a RUN_CANCEL_RUNNING history row with a result",
            "UPDATE horsies_task_history SET terminalization_kind = 'RUN_CANCEL_RUNNING', \
             result_payload = convert_to('{}', 'UTF8'), result_digest = sha256(convert_to('{}', 'UTF8')) \
             WHERE task_id = $1",
            ACTION_TASK,
            &["horsies_task_history_result_domain"],
        ),
        (
            "the old kind name WORKFLOW_CANCEL_WORKFLOW",
            "UPDATE horsies_task_history SET terminalization_kind = 'WORKFLOW_CANCEL_WORKFLOW' \
             WHERE task_id = $1",
            ACTION_TASK,
            &["horsies_task_history_kind_known"],
        ),
        (
            "a DURABLE_TURN history row",
            "UPDATE horsies_task_history SET task_origin = 'DURABLE_TURN' WHERE task_id = $1",
            ACTION_TASK,
            &[
                "horsies_task_history_run_link_by_origin",
                "horsies_task_history_task_origin_known",
            ],
        ),
    ];
    for (case, statement, id, constraints) in cases {
        assert_check_refused(client.execute(statement, &[&id]).await, constraints, case);
    }
    let running_cancel = client
        .execute(
            "UPDATE horsies_task_history SET terminalization_kind = 'RUN_CANCEL_RUNNING' \
             WHERE task_id = $1",
            &[&ACTION_TASK],
        )
        .await
        .unwrap_or_else(|error| panic!("a running cancel with no result: {}", describe(&error)));
    assert_eq!(running_cancel, 1);
}

/// The CHECK `horsies_task_history_rerun_input_shape` admits a stored rerun
/// input on `PLAIN` and `RUN_REACTION`: a moved `PLAIN` row with its `INLINE`
/// rerun input becomes a `RUN_REACTION` row with the run link, and is
/// admitted. As a `RUN_ACTION` row the same rerun input is refused.
#[tokio::test]
async fn a_run_reaction_history_row_keeps_a_rerun_input_and_a_run_action_row_does_not() {
    let database = database_with_a_run().await;
    let session = database.session().await;
    let client = session.client();
    insert_task(client, PLAIN_TASK, "PENDING", "PLAIN", None).await;
    let moved = client
        .query(EXPIRE_PENDING_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("move the due row: {}", describe(&error)));
    assert_eq!(moved.len(), 1);
    assert_eq!(
        history_rows(client).await,
        [(PLAIN_TASK, "PLAIN".to_owned(), None, "INLINE".to_owned())]
    );
    let reaction = client
        .execute(
            "UPDATE horsies_task_history SET task_origin = 'RUN_REACTION', run_id = $2 \
             WHERE task_id = $1",
            &[&PLAIN_TASK, &RUN],
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "an INLINE rerun input on a RUN_REACTION row: {}",
                describe(&error)
            )
        });
    assert_eq!(reaction, 1);
    assert_check_refused(
        client
            .execute(
                "UPDATE horsies_task_history SET task_origin = 'RUN_ACTION' WHERE task_id = $1",
                &[&PLAIN_TASK],
            )
            .await,
        &["horsies_task_history_rerun_input_shape"],
        "an INLINE rerun input on a RUN_ACTION row",
    );
}

/// The CHECK `horsies_task_history_rerun_input_shape` admits a declined
/// rerun input (`DECLINED_BY_POLICY`, no stored input) on a `RUN_REACTION`
/// row, and refuses it on a `RUN_ACTION` row.
#[tokio::test]
async fn a_run_reaction_history_row_keeps_a_declined_rerun_input_and_a_run_action_row_does_not() {
    let database = database_with_a_run().await;
    let session = database.session().await;
    let client = session.client();
    insert_task(client, PLAIN_TASK, "PENDING", "PLAIN", None).await;
    let moved = client
        .query(EXPIRE_PENDING_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("move the due row: {}", describe(&error)));
    assert_eq!(moved.len(), 1);
    let declined = client
        .execute(
            "UPDATE horsies_task_history SET task_origin = 'RUN_REACTION', run_id = $2, \
             rerun_input_disposition = 'DECLINED_BY_POLICY', rerun_input_version = NULL, \
             rerun_input_digest = NULL, rerun_input_inline = NULL \
             WHERE task_id = $1",
            &[&PLAIN_TASK, &RUN],
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "a DECLINED_BY_POLICY rerun input on a RUN_REACTION row: {}",
                describe(&error)
            )
        });
    assert_eq!(declined, 1);
    assert_check_refused(
        client
            .execute(
                "UPDATE horsies_task_history SET task_origin = 'RUN_ACTION' WHERE task_id = $1",
                &[&PLAIN_TASK],
            )
            .await,
        &["horsies_task_history_rerun_input_shape"],
        "a DECLINED_BY_POLICY rerun input on a RUN_ACTION row",
    );
}

/// The live run link has one foreign key, to `horsies_runs`, with
/// `ON DELETE NO ACTION`: a delete of a run that a live row links fails. The
/// history table has no foreign key.
#[tokio::test]
async fn the_live_run_link_has_a_no_action_foreign_key_and_the_history_link_has_none() {
    let database = database_with_a_run().await;
    let session = database.session().await;
    let client = session.client();
    let keys = client
        .query(
            "SELECT conname::text, confrelid::regclass::text, confdeltype::text
             FROM pg_constraint
             WHERE conrelid = 'horsies_tasks'::regclass AND contype = 'f'",
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("read the live foreign keys: {}", describe(&error)));
    let keys: Vec<(String, String, String)> = keys
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        keys,
        [(
            "horsies_tasks_run_id_fkey".to_owned(),
            "horsies_runs".to_owned(),
            "a".to_owned()
        )]
    );
    let history_keys: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_constraint
             WHERE conrelid = 'horsies_task_history'::regclass AND contype = 'f'",
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("read the history foreign keys: {}", describe(&error)))
        .get(0);
    assert_eq!(history_keys, 0);
    insert_task(client, ACTION_TASK, "PENDING", "RUN_ACTION", Some(RUN)).await;
    let refused = client
        .execute("DELETE FROM horsies_runs WHERE id = $1", &[&RUN])
        .await
        .expect_err("the delete of a linked run fails");
    let database_error = refused
        .as_db_error()
        .unwrap_or_else(|| panic!("not a server error: {refused}"));
    assert_eq!(database_error.code(), &SqlState::FOREIGN_KEY_VIOLATION);
    assert_eq!(
        database_error.constraint(),
        Some("horsies_tasks_run_id_fkey")
    );
}

/// The live rows of the database: id, status, origin, run link.
async fn live_rows(client: &Client) -> Vec<(Uuid, String, String, Option<Uuid>)> {
    client
        .query(LIVE_ROWS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the live rows: {}", describe(&error)))
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// A stale `CLAIMED` `RUN_ACTION` row (no node row, no beat) is requeued by
/// the beat-age arm, and another one by the owner-gone arm; each keeps its
/// origin and its run link.
#[tokio::test]
async fn a_stale_claimed_run_action_row_is_requeued_under_both_evidence_arms() {
    let database = database_with_a_run().await;
    let session = database.session().await;
    let client = session.client();
    insert_task(
        client,
        CLAIMED_ACTION_TASK,
        "CLAIMED",
        "RUN_ACTION",
        Some(RUN),
    )
    .await;
    let beat_age: Vec<Uuid> = client
        .query(
            "SELECT task_id FROM horsies_requeue_stale_claims('BEAT_AGE', 1000, NULL, NULL, 10000)",
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("the beat-age requeue: {}", describe(&error)))
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(beat_age, [CLAIMED_ACTION_TASK]);
    insert_task(
        client,
        SECOND_CLAIMED_ACTION_TASK,
        "CLAIMED",
        "RUN_ACTION",
        Some(RUN),
    )
    .await;
    let owner_gone: Vec<Uuid> = client
        .query(
            "SELECT task_id FROM horsies_requeue_stale_claims('OWNER_GONE', NULL, $1, now(), 10000)",
            &[&WORKER],
        )
        .await
        .unwrap_or_else(|error| panic!("the owner-gone requeue: {}", describe(&error)))
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(owner_gone, [SECOND_CLAIMED_ACTION_TASK]);
    assert_eq!(
        live_rows(client).await,
        [
            (
                CLAIMED_ACTION_TASK,
                "PENDING".to_owned(),
                "RUN_ACTION".to_owned(),
                Some(RUN)
            ),
            (
                SECOND_CLAIMED_ACTION_TASK,
                "PENDING".to_owned(),
                "RUN_ACTION".to_owned(),
                Some(RUN)
            ),
        ]
    );
}

/// The history rows of the database: id, origin, run link, rerun input
/// disposition.
async fn history_rows(client: &Client) -> Vec<(Uuid, String, Option<Uuid>, String)> {
    client
        .query(HISTORY_ROWS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the history rows: {}", describe(&error)))
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// While another session holds the run row (`FOR UPDATE`), an insert of a
/// row that links it waits (its foreign key check reads the run row), and
/// the moves of linked rows do not: the batch move of a `PENDING`
/// `RUN_ACTION` row and the single move of a `CLAIMED` one commit within a
/// 200 ms lock wait. Each history row keeps the origin and the run link; the
/// `PLAIN` row keeps no run link and its rerun input.
#[tokio::test]
async fn a_move_keeps_the_origin_and_the_run_link_and_does_not_wait_for_the_run_row() {
    let database = database_with_a_run().await;
    let holder = database.session().await;
    let mover = database.session().await;
    let client = mover.client();
    insert_task(client, PLAIN_TASK, "PENDING", "PLAIN", None).await;
    insert_task(client, ACTION_TASK, "PENDING", "RUN_ACTION", Some(RUN)).await;
    insert_task(
        client,
        CLAIMED_ACTION_TASK,
        "CLAIMED",
        "RUN_ACTION",
        Some(RUN),
    )
    .await;
    holder
        .client()
        .batch_execute(
            "BEGIN; SELECT 1 FROM horsies_runs WHERE id = '00000000-0000-4000-8000-0000000000a1' \
             FOR UPDATE",
        )
        .await
        .unwrap_or_else(|error| panic!("hold the run row: {}", describe(&error)));
    client
        .batch_execute(NO_WAIT_LOCK_TIMEOUT_SQL)
        .await
        .unwrap_or_else(|error| panic!("set the lock wait: {}", describe(&error)));
    let linked_insert = client
        .execute(
            TASK_ROW_SQL,
            &[&WAITING_ACTION_TASK, &"PENDING", &"RUN_ACTION", &Some(RUN)],
        )
        .await
        .expect_err("an insert of a linked row waits for the run row");
    assert_eq!(
        linked_insert.code(),
        Some(&SqlState::LOCK_NOT_AVAILABLE),
        "{}",
        describe(&linked_insert)
    );
    let moved = client
        .query(EXPIRE_PENDING_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("the batch move: {}", describe(&error)));
    assert_eq!(moved.len(), 2);
    let _single = client
        .query(EXPIRE_CLAIMED_ROW_SQL, &[&CLAIMED_ACTION_TASK])
        .await
        .unwrap_or_else(|error| panic!("the single move: {}", describe(&error)));
    holder
        .client()
        .batch_execute("ROLLBACK")
        .await
        .unwrap_or_else(|error| panic!("release the run row: {}", describe(&error)));
    assert_eq!(
        history_rows(client).await,
        [
            (PLAIN_TASK, "PLAIN".to_owned(), None, "INLINE".to_owned()),
            (
                ACTION_TASK,
                "RUN_ACTION".to_owned(),
                Some(RUN),
                "NEVER_ELIGIBLE".to_owned()
            ),
            (
                CLAIMED_ACTION_TASK,
                "RUN_ACTION".to_owned(),
                Some(RUN),
                "NEVER_ELIGIBLE".to_owned()
            ),
        ]
    );
    assert!(live_rows(client).await.is_empty());
}

/// After the whole chain and the reader publication, no function body names
/// the old column `is_workflow_task`: each function that read or wrote the
/// boolean reads or writes `task_origin`. A PL/pgSQL body is checked at run
/// time only, so a body that kept the old column installs and fails only
/// on the branch that reads it.
#[tokio::test]
async fn no_function_body_names_the_old_origin_column() {
    let database = BaselineDatabase::create(&[PUBLISH_READERS_SQL]).await;
    let session = database.session().await;
    let bodies: Vec<String> = session
        .client()
        .query(OLD_ORIGIN_COLUMN_BODIES_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the function bodies: {}", describe(&error)))
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect();
    assert_eq!(bodies, Vec::<String>::new());
}
