//! The send in the caller's transaction of migration 1019: the
//! single-session cases (`cases/send_in_cases.sql`), and the cases of two
//! sessions: the answer read before and after the caller's commit, a
//! rollback, two transactions that send one key (`READ COMMITTED` with a
//! commit or a rollback of the first, and `REPEATABLE READ`), and the lock
//! that a replayed or refused send holds while the caller's transaction
//! stays open.

use std::time::Duration;

use tokio_postgres::error::SqlState;

use super::harness::{describe, BaselineDatabase, Session};

const CASES_SQL: &str = include_str!("cases/send_in_cases.sql");

/// The setup of the two-session cases: a provenance reader that finds no
/// history row (the published reader is rendered by the install), and one
/// send in the caller's transaction of the task `sin2.task` as `$1`, keyed
/// with the digest of `$2` (unkeyed when NULL), with the fingerprint of
/// `$3`, at the line of the build on the stored installation. It returns
/// `outcome:holder` (`-` for no holder).
const SETUP_SQL: &str = r#"
CREATE FUNCTION horsies_task_provenance_staged(p_task_id uuid)
RETURNS TABLE (
    task_id uuid, status text, terminal_at timestamptz, terminalization_kind text, is_workflow_task boolean,
    command_fingerprint_version smallint, command_fingerprint bytea, sent_at timestamptz
)
LANGUAGE sql STABLE AS $$
    SELECT NULL::uuid, NULL::text, NULL::timestamptz, NULL::text, NULL::boolean, NULL::smallint, NULL::bytea,
        NULL::timestamptz
    WHERE FALSE
$$;

CREATE FUNCTION sin2_send(p_command uuid, p_key_seed text, p_fingerprint_seed text) RETURNS text
LANGUAGE sql AS $$
    SELECT s.outcome || ':' || COALESCE(s.holder_task_id::text, '-')
    FROM horsies_send_in(
        build_release_line(), (SELECT installation_id FROM horsies_installation), p_command, 'sin2.task', 'q_sin2',
        100, '{}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL, now(), 'NOW', NULL, NULL, 1::smallint,
        sha256(p_fingerprint_seed::bytea),
        CASE WHEN p_key_seed IS NULL THEN 'UNKEYED' ELSE 'KEYED' END,
        CASE WHEN p_key_seed IS NOT NULL THEN sha256(p_key_seed::bytea) END,
        CASE WHEN p_key_seed IS NOT NULL THEN 1::smallint END,
        CASE WHEN p_key_seed IS NOT NULL THEN interval '1 hour' END,
        'NO_CARRIER', NULL, NULL
    ) s
$$;

-- One plain keyed send (horsies_enqueue_task) of sin2.task as p_id, keyed with the digest of p_key_seed, with the
-- fingerprint of p_fingerprint_seed. It returns outcome:task_id.
CREATE FUNCTION sin2_plain_send(p_id uuid, p_key_seed text, p_fingerprint_seed text) RETURNS text
LANGUAGE sql AS $$
    SELECT e.outcome || ':' || e.task_id::text
    FROM horsies_enqueue_task(
        p_id, 'sin2.task', 'q_sin2', 100, '{}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL, now(), 'NOW', NULL, NULL,
        1::smallint, sha256(p_fingerprint_seed::bytea), 'FIRST_RUN', NULL, NULL, 'KEYED', sha256(p_key_seed::bytea),
        1::smallint, interval '1 hour', 'FIRST', 'NO_CARRIER', NULL, NULL, build_release_line()
    ) e
$$;

-- The write of the key's reservation at the end of its task, as the single move runs it
-- (horsies_move_task_to_history) and as the batched move runs it (horsies_move_tasks_to_history).
CREATE FUNCTION sin2_end_holder(p_key_seed text, p_holder uuid) RETURNS boolean LANGUAGE sql AS $$
    SELECT horsies_key_reservation_terminalize(sha256(p_key_seed::bytea), p_holder, now())
$$;

CREATE FUNCTION sin2_end_holder_batch(p_key_seed text, p_holder uuid) RETURNS integer LANGUAGE sql AS $$
    SELECT horsies_key_reservation_terminalize_batch(ARRAY[sha256(p_key_seed::bytea)], ARRAY[p_holder], now())
$$;

-- One FOR UPDATE NOWAIT attempt at the reservation of the key: LOCKED, or BUSY when another transaction holds a lock
-- that conflicts with it (as a delete of the reservation would wait). The lock ends with the calling statement.
CREATE FUNCTION sin2_try_lock_for_update(p_key_seed text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM horsies_key_reservations
    WHERE idempotency_key_digest = sha256(p_key_seed::bytea)
    FOR UPDATE NOWAIT;
    RETURN 'LOCKED';
EXCEPTION WHEN lock_not_available THEN
    RETURN 'BUSY';
END
$$;
"#;

const SEND_SQL: &str = "SELECT sin2_send($1, $2, $3)";

const PLAIN_SEND_SQL: &str = "SELECT sin2_plain_send($1, $2, $3)";

const END_HOLDER_SQL: &str = "SELECT sin2_end_holder($1, $2)";

const END_HOLDER_BATCH_SQL: &str = "SELECT sin2_end_holder_batch($1, $2)";

const TRY_LOCK_FOR_UPDATE_SQL: &str = "SELECT sin2_try_lock_for_update($1)";

const DISPOSITION_SQL: &str =
    "SELECT disposition::text FROM horsies_key_reservations WHERE idempotency_key_digest = sha256($1::text::bytea)";

/// The lock wait of the session that must not wait on the caller's open
/// transaction: a wait ends with `55P03` within this bound and fails the
/// test.
const NO_WAIT_LOCK_TIMEOUT_SQL: &str = "SET lock_timeout = '2s'";

const RESULT_SQL: &str = "SELECT source FROM horsies_command_result($1)";

/// Task rows, answer rows and key reservations that name `$1`.
const WRITTEN_SQL: &str = "SELECT (SELECT count(*) FROM horsies_tasks WHERE id = $1), \
     (SELECT count(*) FROM horsies_command_answers WHERE command_id = $1), \
     (SELECT count(*) FROM horsies_key_reservations WHERE task_id = $1)";

/// Tasks of `sin2.task`.
const TASKS_SQL: &str = "SELECT count(*) FROM horsies_tasks WHERE task_name = 'sin2.task'";

/// Polls of the waiting session's wait event before the test fails.
const LOCK_WAIT_POLLS: u32 = 200;

const LOCK_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Bound on the second send after the first transaction ended.
const CONTENDER_TIMEOUT: Duration = Duration::from_secs(10);

const WAIT_EVENT_SQL: &str = "SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1";

/// The command id of case number `case`, a UUIDv7-shaped id.
fn command(case: u64) -> uuid::Uuid {
    uuid::Uuid::parse_str(&format!("00000000-0000-7000-8000-{case:012x}")).expect("a UUID")
}

/// A failed case raises with its label, which fails this test with the case
/// in the error.
#[tokio::test]
async fn single_session_cases() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    session
        .run_script_rolled_back("send_in_cases.sql", CASES_SQL)
        .await;
}

/// One send on `session`: its `outcome:holder`.
async fn send(session: &Session, id: uuid::Uuid, key: Option<&str>, fingerprint: &str) -> String {
    session
        .client()
        .query_one(SEND_SQL, &[&id, &key, &fingerprint])
        .await
        .unwrap_or_else(|error| panic!("send {id}: {}", describe(&error)))
        .get(0)
}

/// The source that `horsies_command_result` answers for `id`.
async fn result_source(session: &Session, id: uuid::Uuid) -> String {
    session
        .client()
        .query_one(RESULT_SQL, &[&id])
        .await
        .unwrap_or_else(|error| panic!("read command {id}: {}", describe(&error)))
        .get(0)
}

/// Task rows, answer rows and key reservations that name `id`.
async fn written(session: &Session, id: uuid::Uuid) -> (i64, i64, i64) {
    let row = session
        .client()
        .query_one(WRITTEN_SQL, &[&id])
        .await
        .unwrap_or_else(|error| panic!("count what {id} wrote: {}", describe(&error)));
    (row.get(0), row.get(1), row.get(2))
}

/// One plain keyed send of `id` on `session`: its `outcome:task_id`.
async fn plain_send(session: &Session, id: uuid::Uuid, key: &str, fingerprint: &str) -> String {
    session
        .client()
        .query_one(PLAIN_SEND_SQL, &[&id, &key, &fingerprint])
        .await
        .unwrap_or_else(|error| panic!("plain send {id}: {}", describe(&error)))
        .get(0)
}

/// One statement of `sql` with the key `key` and the task `holder`: its
/// one value.
async fn holder_write<T>(session: &Session, sql: &str, key: &str, holder: uuid::Uuid) -> T
where
    T: for<'row> tokio_postgres::types::FromSql<'row>,
{
    session
        .client()
        .query_one(sql, &[&key, &holder])
        .await
        .unwrap_or_else(|error| panic!("{sql} for {holder}: {}", describe(&error)))
        .get(0)
}

async fn one_text(session: &Session, sql: &str, key: &str) -> String {
    session
        .client()
        .query_one(sql, &[&key])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {}", describe(&error)))
        .get(0)
}

async fn tasks(session: &Session) -> i64 {
    session
        .client()
        .query_one(TASKS_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("count the tasks: {}", describe(&error)))
        .get(0)
}

/// Waits until the backend `pid` waits on a lock.
///
/// # Panics
///
/// When the session does not wait within [`LOCK_WAIT_POLLS`] reads.
async fn wait_until_blocked(observer: &Session, pid: i32) {
    for _ in 0..LOCK_WAIT_POLLS {
        let row = observer
            .client()
            .query_opt(WAIT_EVENT_SQL, &[&pid])
            .await
            .unwrap_or_else(|error| panic!("read the wait event: {}", describe(&error)));
        if row.is_some_and(|row| row.get::<_, Option<&str>>(0) == Some("Lock")) {
            return;
        }
        tokio::time::sleep(LOCK_WAIT_POLL_INTERVAL).await;
    }
    panic!("session {pid} never waited on a lock");
}

/// A read from another session before the caller's commit answers
/// `NOT_RECORDED`; after the commit it answers the task.
#[tokio::test]
async fn the_answer_is_recorded_at_the_callers_commit() {
    let database = BaselineDatabase::create(&[SETUP_SQL]).await;
    let (caller, reader) = (database.session().await, database.session().await);
    let id = command(1);
    caller.run_script("BEGIN", "BEGIN").await;
    assert_eq!(send(&caller, id, None, "f1").await, "ENQUEUED:-");
    assert_eq!(result_source(&reader, id).await, "NOT_RECORDED");
    caller.run_script("COMMIT", "COMMIT").await;
    assert_eq!(result_source(&reader, id).await, "TASK");
}

/// A rollback leaves no task, no key reservation and no answer.
#[tokio::test]
async fn a_rollback_leaves_no_task_no_reservation_and_no_answer() {
    let database = BaselineDatabase::create(&[SETUP_SQL]).await;
    let (caller, reader) = (database.session().await, database.session().await);
    let (enqueued, refused) = (command(2), command(3));
    let holder = command(4);
    assert_eq!(
        send(&reader, holder, Some("held"), "f-held").await,
        "ENQUEUED:-"
    );
    caller.run_script("BEGIN", "BEGIN").await;
    assert_eq!(
        send(&caller, enqueued, Some("k2"), "f2").await,
        "ENQUEUED:-"
    );
    assert_eq!(
        send(&caller, refused, Some("held"), "f-other").await,
        format!("REFUSED_KEY_CONFLICT:{holder}")
    );
    assert_eq!(written(&caller, enqueued).await, (1, 0, 1));
    assert_eq!(written(&caller, refused).await, (0, 1, 0));
    caller.run_script("ROLLBACK", "ROLLBACK").await;
    assert_eq!(written(&reader, enqueued).await, (0, 0, 0));
    assert_eq!(written(&reader, refused).await, (0, 0, 0));
    assert_eq!(result_source(&reader, enqueued).await, "NOT_RECORDED");
    assert_eq!(result_source(&reader, refused).await, "NOT_RECORDED");
}

/// Two `READ COMMITTED` transactions send one key. The second waits for the
/// first; after the first commits, the second answers from the first's key:
/// `KEY_REPLAYED` for the same command, `REFUSED_KEY_CONFLICT` for another.
/// One task holds the key.
#[tokio::test]
async fn the_second_of_two_sends_of_one_key_waits_and_answers_from_the_first() {
    for (fingerprint, expected) in [
        ("f-same", "KEY_REPLAYED"),
        ("f-other", "REFUSED_KEY_CONFLICT"),
    ] {
        let database = BaselineDatabase::create(&[SETUP_SQL]).await;
        let (first, second, observer) = (
            database.session().await,
            database.session().await,
            database.session().await,
        );
        let (first_id, second_id) = (command(5), command(6));
        first.run_script("BEGIN", "BEGIN").await;
        second.run_script("BEGIN", "BEGIN").await;
        assert_eq!(
            send(&first, first_id, Some("k5"), "f-same").await,
            "ENQUEUED:-"
        );
        let contender = send(&second, second_id, Some("k5"), fingerprint);
        let commit_after_wait = async {
            wait_until_blocked(&observer, second.backend_pid()).await;
            first.run_script("COMMIT", "COMMIT").await;
        };
        let (answer, ()) = tokio::join!(
            async {
                tokio::time::timeout(CONTENDER_TIMEOUT, contender)
                    .await
                    .expect("the second send ends after the first committed")
            },
            commit_after_wait,
        );
        assert_eq!(answer, format!("{expected}:{first_id}"));
        second.run_script("COMMIT", "COMMIT").await;
        assert_eq!(tasks(&observer).await, 1, "{expected}");
        assert_eq!(written(&observer, second_id).await, (0, 1, 0), "{expected}");
    }
}

/// When the first of two `READ COMMITTED` transactions of one key rolls
/// back, the second enqueues its own task.
#[tokio::test]
async fn the_second_send_of_one_key_enqueues_when_the_first_rolls_back() {
    let database = BaselineDatabase::create(&[SETUP_SQL]).await;
    let (first, second, observer) = (
        database.session().await,
        database.session().await,
        database.session().await,
    );
    let (first_id, second_id) = (command(7), command(8));
    first.run_script("BEGIN", "BEGIN").await;
    second.run_script("BEGIN", "BEGIN").await;
    assert_eq!(send(&first, first_id, Some("k7"), "f7").await, "ENQUEUED:-");
    let contender = send(&second, second_id, Some("k7"), "f7");
    let rollback_after_wait = async {
        wait_until_blocked(&observer, second.backend_pid()).await;
        first.run_script("ROLLBACK", "ROLLBACK").await;
    };
    let (answer, ()) = tokio::join!(
        async {
            tokio::time::timeout(CONTENDER_TIMEOUT, contender)
                .await
                .expect("the second send ends after the first rolled back")
        },
        rollback_after_wait,
    );
    assert_eq!(answer, "ENQUEUED:-");
    second.run_script("COMMIT", "COMMIT").await;
    assert_eq!(written(&observer, first_id).await, (0, 0, 0));
    assert_eq!(written(&observer, second_id).await, (1, 0, 1));
}

/// Under `REPEATABLE READ`, a send whose snapshot is older than the commit
/// of another send of the same key is refused with `40001`; the retry of the
/// whole transaction answers `KEY_REPLAYED`. One task holds the key.
#[tokio::test]
async fn a_repeatable_read_send_after_another_commit_of_its_key_is_a_serialization_failure() {
    let database = BaselineDatabase::create(&[SETUP_SQL]).await;
    let (first, second, observer) = (
        database.session().await,
        database.session().await,
        database.session().await,
    );
    let (first_id, second_id, retry_id) = (command(9), command(10), command(11));
    second
        .run_script("BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1")
        .await;
    assert_eq!(send(&first, first_id, Some("k9"), "f9").await, "ENQUEUED:-");
    let refused = second
        .client()
        .query_one(SEND_SQL, &[&second_id, &Some("k9"), &"f9"])
        .await
        .expect_err("the snapshot is older than the key's commit");
    assert_eq!(
        refused.code(),
        Some(&SqlState::T_R_SERIALIZATION_FAILURE),
        "{}",
        describe(&refused)
    );
    second.run_script("ROLLBACK", "ROLLBACK").await;
    second
        .run_script("BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await;
    assert_eq!(
        send(&second, retry_id, Some("k9"), "f9").await,
        format!("KEY_REPLAYED:{first_id}")
    );
    second.run_script("COMMIT", "COMMIT").await;
    assert_eq!(tasks(&observer).await, 1);
}

/// A send in the caller's transaction that replays a held key, or is
/// refused by it, holds the key's reservation `FOR KEY SHARE` until the
/// caller's transaction ends, and no other session waits for it: the end
/// write of the key's task (the single move's and the batched move's
/// reservation update) and plain sends of the key end within
/// [`NO_WAIT_LOCK_TIMEOUT_SQL`]. A lock that a delete of the reservation
/// takes is still refused while the caller's transaction is open. One case
/// per answer: `KEY_REPLAYED` and `REFUSED_KEY_CONFLICT`.
#[tokio::test]
async fn a_replayed_or_refused_send_holds_no_lock_that_the_end_of_the_holder_or_a_plain_send_waits_for(
) {
    for (fingerprint, expected) in [
        ("f-held", "KEY_REPLAYED"),
        ("f-other", "REFUSED_KEY_CONFLICT"),
    ] {
        let database = BaselineDatabase::create(&[SETUP_SQL]).await;
        let (caller, other) = (database.session().await, database.session().await);
        other
            .run_script("NO_WAIT_LOCK_TIMEOUT_SQL", NO_WAIT_LOCK_TIMEOUT_SQL)
            .await;
        let (holder, sent) = (command(12), command(13));
        assert_eq!(
            plain_send(&other, holder, "held", "f-held").await,
            format!("INSERTED:{holder}")
        );
        caller.run_script("BEGIN", "BEGIN").await;
        assert_eq!(
            send(&caller, sent, Some("held"), fingerprint).await,
            format!("{expected}:{holder}")
        );

        assert_eq!(
            one_text(&other, TRY_LOCK_FOR_UPDATE_SQL, "held").await,
            "BUSY",
            "{expected}: the caller's transaction holds the reservation"
        );
        other.run_script("BEGIN", "BEGIN").await;
        assert!(
            holder_write::<bool>(&other, END_HOLDER_SQL, "held", holder).await,
            "{expected}: the single move's reservation write"
        );
        other.run_script("ROLLBACK", "ROLLBACK").await;
        assert_eq!(
            plain_send(&other, command(14), "held", "f-held").await,
            format!("KEY_REPLAY:{holder}"),
            "{expected}"
        );
        assert_eq!(
            plain_send(&other, command(15), "held", "f-other").await,
            format!("KEY_CONFLICT:{holder}"),
            "{expected}"
        );
        assert_eq!(
            holder_write::<i32>(&other, END_HOLDER_BATCH_SQL, "held", holder).await,
            1,
            "{expected}: the batched move's reservation write"
        );

        caller.run_script("COMMIT", "COMMIT").await;
        assert_eq!(written(&other, sent).await, (0, 1, 0), "{expected}");
        assert_eq!(
            one_text(&other, DISPOSITION_SQL, "held").await,
            "TERMINAL",
            "{expected}"
        );
    }
}
