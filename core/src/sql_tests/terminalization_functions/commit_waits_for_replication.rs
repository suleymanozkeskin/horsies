//! Each answer that reports an earlier commit commits with a wait for
//! synchronous replication (migration 1027; the command reads from
//! migration 1029).
//!
//! - PostgreSQL waits for the synchronous standbys at a commit only when the
//!   transaction took a transaction id and wrote WAL before its commit
//!   record. A transaction id alone commits with no wait. Each test reads
//!   both facts, so no standby is needed.
//! - Each test commits the earlier write first, in autocommit. Then it runs
//!   the answer that finds that write twice, each time in a transaction that
//!   is rolled back: once for its rows and its transaction id, once under
//!   `EXPLAIN (ANALYZE, WAL)` for the WAL records of the call
//!   ([`commit_waits::call_writes`]).
//! - The answers for a live row lock that row, and a row lock writes WAL:
//!   one test pins that for a lost claim.
//! - The helper writes its WAL record for a role with the privileges of an
//!   application role only: no superuser, no `REPLICATION`.
//! - A command read that answers `NOT_RECORDED` reports no commit: it takes
//!   no transaction id, so its commit writes no commit record and does not
//!   wait (a hint bit that the read sets may write a full page image, which
//!   needs no transaction id).

use super::*;
use crate::broker::release_line::RELEASE_LINE;
use crate::test_support::commit_waits::{self, CallWrites};

/// The helper of migration 1027 alone.
const HELPER_SQL: &str = "SELECT horsies_commit_waits_for_replication()";

/// The batched plain success of the finalize batcher for one row, with no
/// placement observed. Parameters: `$1` task id, `$2` claimed_at, `$3`
/// result, `$4` worker id.
const SUCCESS_BATCH_SQL: &str = "
    SELECT outcome
    FROM horsies_complete_tasks_fused(
        ARRAY[CAST($1 AS uuid)], ARRAY[CAST($2 AS timestamptz)], ARRAY[CAST($3 AS text)],
        CAST($4 AS text), TRUE, ARRAY['NOT_OBSERVED'], ARRAY[NULL::bigint]
    )
";

/// One send (`horsies_enqueue_task`) of the task `$1` at `$2`, with the
/// fingerprint of the seed `$3`, keyed with the digest of `$4` (unkeyed
/// when NULL), as the send kind `$5` (FIRST or REPEAT), at the release line
/// `$6`, in the retention class `$7`.
const SEND_SQL: &str = "
    SELECT outcome
    FROM horsies_enqueue_task(
        CAST($1 AS uuid), 'commit.waits.test', 'default', 100, '{}', NULL, 'ISOLATED', CAST($7 AS text), TRUE, 0,
        NULL, CAST($2 AS timestamptz), 'NOW', NULL, NULL, 1::smallint, sha256(convert_to(CAST($3 AS text), 'UTF8')),
        'FIRST_RUN', NULL, NULL,
        CASE WHEN CAST($4 AS text) IS NULL THEN 'UNKEYED' ELSE 'KEYED' END,
        CASE WHEN CAST($4 AS text) IS NOT NULL THEN sha256(convert_to(CAST($4 AS text), 'UTF8')) END,
        CASE WHEN CAST($4 AS text) IS NOT NULL THEN 1::smallint END,
        CASE WHEN CAST($4 AS text) IS NOT NULL THEN interval '1 hour' END,
        CAST($5 AS text), 'NO_CARRIER', NULL, NULL, CAST($6 AS integer)
    )
";

/// Sets the node of the task `$1` to COMPLETED, as a phase 2 that applied
/// leaves it (no phase-2 record).
const NODE_COMPLETED_SQL: &str = "
    UPDATE horsies_workflow_tasks SET status = 'COMPLETED', completed_at = NOW() WHERE task_id = CAST($1 AS uuid)
";

/// Phase 2 of a workflow task (`horsies_workflow_node_finish`): the
/// disposition of its outcome row. Parameter `$1` is the task id.
const NODE_FINISH_SQL: &str = "
    SELECT disposition
    FROM horsies_workflow_node_finish(CAST($1 AS uuid), FALSE, 'NONE')
    WHERE row_kind = 'OUTCOME'
";

/// Sets the workflow `$1` to PAUSED, as an earlier pause leaves it.
const WORKFLOW_PAUSED_SQL: &str = "UPDATE horsies_workflows SET status = 'PAUSED' WHERE id = $1";

/// The pause of the workflow `$1` at the release line `$2`.
const PAUSE_SQL: &str = "SELECT outcome FROM horsies_workflow_pause($1, CAST($2 AS integer))";

/// The resume of the workflow `$1` at the release line `$2`: the
/// disposition of its outcome row.
const RESUME_SQL: &str = "
    SELECT disposition FROM horsies_workflow_resume($1, CAST($2 AS integer)) WHERE row_kind = 'OUTCOME'
";

/// The recorded answer of the command `$1`.
const COMMAND_RESULT_SQL: &str = "SELECT source FROM horsies_command_result(CAST($1 AS uuid))";

/// The recorded answer of the rerun command `$1`.
const RERUN_COMMAND_RESULT_SQL: &str =
    "SELECT source FROM horsies_rerun_command_result(CAST($1 AS uuid))";

/// The answer row of a key replay for the command `$1`, whose subject is the
/// task `$2`, with no expiry: the row that a keyed send in the caller's
/// transaction records when it finds the key's task.
const KEY_REPLAY_ANSWER_SQL: &str = "
    INSERT INTO horsies_command_answers
        (command_id, command_kind, answer, subject_task_id, recorded_at, expires_at, answer_detail, source_task_id)
    VALUES ($1, 'TASK_SEND', 'KEY_REPLAYED', $2, now(), NULL, NULL, NULL)
";

/// The first release line row at the line `$1`.
const SETTLE_FIRST_LINE_SQL: &str = "SELECT horsies_settle_first_line(CAST($1 AS integer))";

/// The SELECT of the outcome column of the writer statement `writer`, whose
/// first row columns are the shared outcome columns.
fn outcome_of(writer: &str) -> String {
    format!("SELECT w.outcome FROM ({writer}) AS w")
}

/// The sent_at of the task `$1`.
const SENT_AT_SQL: &str = "SELECT sent_at FROM horsies_tasks WHERE id = $1";

/// [`commit_waits::call_writes`] on the connection of `session`.
async fn call_writes(
    session: &Session,
    name: &str,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> CallWrites {
    commit_waits::call_writes(session.client(), name, statement, parameters).await
}

/// Asserts that the call answered `expected` in the text column of its one
/// row, took a transaction id and wrote WAL: its commit waits for
/// synchronous replication.
fn assert_answer_commit_waits(writes: &CallWrites, name: &str, expected: &str) {
    assert_eq!(writes.rows.len(), 1, "{name}: one answer row");
    let answer: String = writes.rows[0].get(0);
    assert_eq!(answer, expected, "{name}: the answer");
    assert!(
        writes.commit_waits(),
        "{name}: the answer took a transaction id: {}, and wrote {} WAL records; its commit waits for the \
         standbys only with both",
        writes.transaction_id_taken,
        writes.wal_records,
    );
}

/// Asserts that the call answered `expected` in the text column of its one
/// row and took no transaction id: its commit writes no commit record and
/// does not wait for synchronous replication.
fn assert_answer_takes_no_transaction_id(writes: &CallWrites, name: &str, expected: &str) {
    assert_eq!(writes.rows.len(), 1, "{name}: one answer row");
    let answer: String = writes.rows[0].get(0);
    assert_eq!(answer, expected, "{name}: the answer");
    assert!(
        !writes.transaction_id_taken,
        "{name}: the answer took a transaction id and wrote {} WAL records; an answer that reports no commit \
         takes none",
        writes.wal_records,
    );
    assert!(!writes.commit_waits(), "{name}: the commit waits");
}

/// Runs `statement` in autocommit and returns the text column of its one
/// row: the earlier commit of a test.
async fn committed_answer(
    session: &Session,
    name: &str,
    statement: &str,
    parameters: &[&(dyn ToSql + Sync)],
) -> String {
    let rows = session
        .client()
        .query(statement, parameters)
        .await
        .unwrap_or_else(|error| panic!("{name}: {}", describe(&error)));
    assert_eq!(rows.len(), 1, "{name}: one answer row");
    rows[0].get(0)
}

/// The sent_at of the sends of these tests.
fn sent_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 8, 4, 8, 0, 0)
        .single()
        .expect("a fixed UTC time")
}

/// One send of `task_id` at `sent_at` with the fingerprint seed
/// `fingerprint`, the key seed `key` (unkeyed for `None`) and the send kind
/// `send_kind`.
async fn send_writes(
    session: &Session,
    task_id: Uuid,
    sent_at: DateTime<Utc>,
    fingerprint: &str,
    key: Option<&str>,
    send_kind: &str,
) -> CallWrites {
    call_writes(
        session,
        "horsies_enqueue_task",
        SEND_SQL,
        &[
            &task_id,
            &sent_at,
            &fingerprint,
            &key,
            &send_kind,
            &RELEASE_LINE.as_sql(),
            &DEFAULT_RETENTION_CLASS_KEY,
        ],
    )
    .await
}

/// The first send of `task_id`, committed.
async fn sent(session: &Session, task_id: Uuid, fingerprint: &str, key: Option<&str>) {
    let outcome = committed_answer(
        session,
        "the first send",
        SEND_SQL,
        &[
            &task_id,
            &sent_at(),
            &fingerprint,
            &key,
            &"FIRST",
            &RELEASE_LINE.as_sql(),
            &DEFAULT_RETENTION_CLASS_KEY,
        ],
    )
    .await;
    assert_eq!(outcome, "INSERTED");
}

/// The plain success of `task_id` under `worker_id` at [`generation`], as
/// the finalize batcher sends it.
async fn success_batch_writes(session: &Session, task_id: Uuid, worker_id: &str) -> CallWrites {
    call_writes(
        session,
        "horsies_complete_tasks_fused",
        SUCCESS_BATCH_SQL,
        &[&task_id, &generation(), &LOCKED_RESULT, &worker_id],
    )
    .await
}

/// The plain success of `task_id` under [`WORKER`], committed.
async fn succeeded(session: &Session, task_id: Uuid) {
    let outcome = committed_answer(
        session,
        "the first success",
        SUCCESS_BATCH_SQL,
        &[&task_id, &generation(), &LOCKED_RESULT, &WORKER],
    )
    .await;
    assert_eq!(outcome, "APPLIED");
}

/// A PENDING plain task with no claim.
fn pending_plain_task() -> Seed {
    Seed {
        status: "PENDING",
        worker_id: None,
        claimed_at: None,
        is_workflow_task: false,
    }
}

/// A RUNNING workflow with no node, committed.
async fn workflow(session: &Session) -> Uuid {
    let workflow_id = Uuid::new_v4();
    let _inserted = run(
        session,
        "insert the workflow",
        WORKFLOW_SQL,
        &[&workflow_id],
    )
    .await;
    workflow_id
}

/// The helper writes one WAL record and takes the transaction id: alone, a
/// transaction id writes none, and its commit does not wait.
#[tokio::test]
async fn the_helper_writes_one_wal_record_and_takes_the_transaction_id() {
    let session = covered().await;
    let writes = call_writes(
        &session,
        "horsies_commit_waits_for_replication",
        HELPER_SQL,
        &[],
    )
    .await;
    assert!(writes.transaction_id_taken);
    assert_eq!(writes.wal_records, 1);
}

/// The finalize batcher sends a plain success again after an unknown
/// outcome: the replay finds the committed end in history and answers
/// ALREADY_APPLIED with a commit that waits.
#[tokio::test]
async fn a_success_batch_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    succeeded(&session, task_id).await;

    let replay = success_batch_writes(&session, task_id, WORKER).await;

    assert_answer_commit_waits(&replay, "the replayed success", "ALREADY_APPLIED");
}

/// A failed attempt sent again after its end committed answers
/// ALREADY_APPLIED with a commit that waits.
#[tokio::test]
async fn a_failed_attempt_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let first = fail_locked(&session, task_id, None).await;
    assert!(
        matches!(first, TerminalizationOutcome::Applied { .. }),
        "{first:?}"
    );
    let failed_reason: Option<&str> = None;

    let replay = call_writes(
        &session,
        "horsies_finish_failed_attempt",
        &outcome_of(FAILED_ATTEMPT_SQL),
        &[
            &task_id,
            &WORKER,
            &generation(),
            &FAIL_RUNNING_RESULT,
            &FAIL_RUNNING_ERROR_CODE,
            &failed_reason,
        ],
    )
    .await;

    assert_answer_commit_waits(&replay, "the replayed failure", "ALREADY_APPLIED");
}

/// The success of a workflow task sent again after its end committed
/// answers ALREADY_APPLIED with a commit that waits.
#[tokio::test]
async fn a_workflow_success_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let task_id = workflow_task(&session).await;
    let first = locked(&session, task_id).await;
    assert!(
        matches!(first, TerminalizationOutcome::Applied { .. }),
        "{first:?}"
    );

    let replay = call_writes(
        &session,
        "horsies_finish_workflow_success",
        &outcome_of(WORKFLOW_SUCCESS_SQL),
        &[&task_id, &WORKER, &generation(), &LOCKED_RESULT],
    )
    .await;

    assert_answer_commit_waits(&replay, "the replayed workflow success", "ALREADY_APPLIED");
}

/// An answer for a live row locks the row: a success of another claim
/// answers LOST_CLAIM with a commit that waits, with no helper call.
#[tokio::test]
async fn a_lost_claim_on_a_live_row_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;

    let refused = success_batch_writes(&session, task_id, OTHER_WORKER).await;

    assert_answer_commit_waits(&refused, "the success of another claim", "LOST_CLAIM");
}

/// An administrative cancel sent again after the cancel committed answers
/// ALREADY_APPLIED with a commit that waits.
#[tokio::test]
async fn an_admin_cancel_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &pending_plain_task()).await;
    let first = cancel_admin(&session, task_id, false).await;
    assert!(
        matches!(first, TerminalizationOutcome::Applied { .. }),
        "{first:?}"
    );
    let include_running = false;

    let replay = call_writes(
        &session,
        "horsies_cancel_task",
        &outcome_of(CANCEL_TASK_SQL),
        &[&task_id, &include_running, &RELEASE_LINE.as_sql()],
    )
    .await;

    assert_answer_commit_waits(&replay, "the replayed cancel", "ALREADY_APPLIED");
}

/// Phase 2 of a workflow task sent again after its node completed (no
/// phase-2 record) answers ALREADY_APPLIED with a commit that waits.
#[tokio::test]
async fn a_node_finish_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let task_id = workflow_task(&session).await;
    let _completed = run(
        &session,
        "complete the node",
        NODE_COMPLETED_SQL,
        &[&task_id],
    )
    .await;

    let replay = call_writes(
        &session,
        "horsies_workflow_node_finish",
        NODE_FINISH_SQL,
        &[&task_id],
    )
    .await;

    assert_answer_commit_waits(&replay, "the replayed node finish", "ALREADY_APPLIED");
}

/// An unkeyed send repeated while its task is live answers SAME_COMMAND
/// from the conflict of the task row insert, with a commit that waits.
#[tokio::test]
async fn a_send_repeated_while_its_task_is_live_commits_with_a_wait() {
    let session = covered().await;
    let task_id = Uuid::new_v4();
    sent(&session, task_id, "live send", None).await;

    let repeat = send_writes(&session, task_id, sent_at(), "live send", None, "REPEAT").await;

    assert_answer_commit_waits(&repeat, "the repeated live send", "SAME_COMMAND");
}

/// An unkeyed send repeated after its task ended answers SAME_COMMAND from
/// history, with a commit that waits. The seeded row carries the
/// fingerprint of its id's text, so the repeat sends that seed and the
/// row's sent_at.
#[tokio::test]
async fn a_send_repeated_after_its_task_ended_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let task_sent_at: DateTime<Utc> = session
        .client()
        .query_one(SENT_AT_SQL, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read the sent_at: {}", describe(&error)))
        .get(0);
    succeeded(&session, task_id).await;

    let repeat = send_writes(
        &session,
        task_id,
        task_sent_at,
        &task_id.to_string(),
        None,
        "REPEAT",
    )
    .await;

    assert_answer_commit_waits(&repeat, "the repeated ended send", "SAME_COMMAND");
}

/// A keyed send of another task id with the key and the fingerprint of a
/// committed send answers KEY_REPLAY: the key reservation row it finds is
/// locked (FOR KEY SHARE), and the commit waits.
#[tokio::test]
async fn a_keyed_send_replayed_commits_with_a_wait() {
    let session = covered().await;
    let key = format!("commit waits key {}", Uuid::new_v4());
    sent(&session, Uuid::new_v4(), "keyed send", Some(&key)).await;

    let replay = send_writes(
        &session,
        Uuid::new_v4(),
        sent_at(),
        "keyed send",
        Some(&key),
        "FIRST",
    )
    .await;

    assert_answer_commit_waits(&replay, "the replayed keyed send", "KEY_REPLAY");
}

/// The read of a command whose task is committed answers TASK with a
/// commit that waits.
#[tokio::test]
async fn a_command_read_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &pending_plain_task()).await;

    let read = call_writes(
        &session,
        "horsies_command_result",
        COMMAND_RESULT_SQL,
        &[&task_id],
    )
    .await;

    assert_answer_commit_waits(&read, "the command read", "TASK");
}

/// The read of a rerun command whose task is committed answers TASK with a
/// commit that waits.
#[tokio::test]
async fn a_rerun_command_read_commits_with_a_wait() {
    let session = covered().await;
    let task_id = seed(&session, &pending_plain_task()).await;

    let read = call_writes(
        &session,
        "horsies_rerun_command_result",
        RERUN_COMMAND_RESULT_SQL,
        &[&task_id],
    )
    .await;

    assert_answer_commit_waits(&read, "the rerun command read", "TASK");
}

/// A key replay answer row, committed for a command id that holds no task.
async fn key_replay_answer(session: &Session) -> Uuid {
    let command_id = Uuid::new_v4();
    let subject_task_id = seed(session, &pending_plain_task()).await;
    let recorded = run(
        session,
        "record the key replay answer",
        KEY_REPLAY_ANSWER_SQL,
        &[&command_id, &subject_task_id],
    )
    .await;
    assert_eq!(recorded, 1);
    command_id
}

/// A task whose end is committed: its row is in history.
async fn history_task(session: &Session) -> Uuid {
    let task_id = seed(session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    succeeded(session, task_id).await;
    task_id
}

/// The read of a command whose answer row is committed answers ANSWER with
/// a commit that waits.
#[tokio::test]
async fn a_command_read_of_an_answer_row_commits_with_a_wait() {
    let session = covered().await;
    let command_id = key_replay_answer(&session).await;

    let read = call_writes(
        &session,
        "horsies_command_result",
        COMMAND_RESULT_SQL,
        &[&command_id],
    )
    .await;

    assert_answer_commit_waits(&read, "the command read of an answer row", "ANSWER");
}

/// The read of a command whose task ended (its row is in history) answers
/// TASK with a commit that waits.
#[tokio::test]
async fn a_command_read_of_a_history_task_commits_with_a_wait() {
    let session = covered().await;
    let task_id = history_task(&session).await;

    let read = call_writes(
        &session,
        "horsies_command_result",
        COMMAND_RESULT_SQL,
        &[&task_id],
    )
    .await;

    assert_answer_commit_waits(&read, "the command read of a history task", "TASK");
}

/// The read of a command that no source holds answers NOT_RECORDED and
/// takes no transaction id: it reports no commit, so nothing waits.
#[tokio::test]
async fn a_command_read_not_recorded_takes_no_transaction_id() {
    let session = covered().await;
    let command_id = Uuid::new_v4();

    let read = call_writes(
        &session,
        "horsies_command_result",
        COMMAND_RESULT_SQL,
        &[&command_id],
    )
    .await;

    assert_answer_takes_no_transaction_id(&read, "the command read of no source", "NOT_RECORDED");
}

/// The read of a rerun command whose answer row is committed answers ANSWER
/// with a commit that waits.
#[tokio::test]
async fn a_rerun_command_read_of_an_answer_row_commits_with_a_wait() {
    let session = covered().await;
    let command_id = key_replay_answer(&session).await;

    let read = call_writes(
        &session,
        "horsies_rerun_command_result",
        RERUN_COMMAND_RESULT_SQL,
        &[&command_id],
    )
    .await;

    assert_answer_commit_waits(&read, "the rerun command read of an answer row", "ANSWER");
}

/// The read of a rerun command whose task ended (its row is in history)
/// answers TASK with a commit that waits.
#[tokio::test]
async fn a_rerun_command_read_of_a_history_task_commits_with_a_wait() {
    let session = covered().await;
    let task_id = history_task(&session).await;

    let read = call_writes(
        &session,
        "horsies_rerun_command_result",
        RERUN_COMMAND_RESULT_SQL,
        &[&task_id],
    )
    .await;

    assert_answer_commit_waits(&read, "the rerun command read of a history task", "TASK");
}

/// The read of a rerun command that no source holds answers NOT_RECORDED
/// and takes no transaction id: it reports no commit, so nothing waits.
#[tokio::test]
async fn a_rerun_command_read_not_recorded_takes_no_transaction_id() {
    let session = covered().await;
    let command_id = Uuid::new_v4();

    let read = call_writes(
        &session,
        "horsies_rerun_command_result",
        RERUN_COMMAND_RESULT_SQL,
        &[&command_id],
    )
    .await;

    assert_answer_takes_no_transaction_id(
        &read,
        "the rerun command read of no source",
        "NOT_RECORDED",
    );
}

/// The first release line settled again on a database that records it
/// answers LINE_RECORDED with a commit that waits.
#[tokio::test]
async fn the_first_line_settled_again_commits_with_a_wait() {
    let session = covered().await;

    let settle = call_writes(
        &session,
        "horsies_settle_first_line",
        SETTLE_FIRST_LINE_SQL,
        &[&RELEASE_LINE.as_sql()],
    )
    .await;

    assert_answer_commit_waits(&settle, "the repeated first line", "LINE_RECORDED");
}

/// A pause sent again after the workflow paused answers NOT_RUNNING with a
/// commit that waits.
#[tokio::test]
async fn a_pause_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let workflow_id = workflow(&session).await;
    let paused = run(
        &session,
        "pause the workflow",
        WORKFLOW_PAUSED_SQL,
        &[&workflow_id],
    )
    .await;
    assert_eq!(paused, 1);

    let repeat = call_writes(
        &session,
        "horsies_workflow_pause",
        PAUSE_SQL,
        &[&workflow_id, &RELEASE_LINE.as_sql()],
    )
    .await;

    assert_answer_commit_waits(&repeat, "the repeated pause", "NOT_RUNNING");
}

/// A resume sent again after the workflow runs answers NOT_PAUSED with a
/// commit that waits.
#[tokio::test]
async fn a_resume_sent_again_commits_with_a_wait() {
    let session = covered().await;
    let workflow_id = workflow(&session).await;

    let repeat = call_writes(
        &session,
        "horsies_workflow_resume",
        RESUME_SQL,
        &[&workflow_id, &RELEASE_LINE.as_sql()],
    )
    .await;

    assert_answer_commit_waits(&repeat, "the repeated resume", "NOT_PAUSED");
}

/// Creates the login role `role` with the privileges of an application role
/// on the installed schema ("the privileges of the horsies functions and
/// tables", Atomic Enqueue and Topology) and no other attribute, and makes
/// it the role of the open transaction.
fn application_role_sql(role: &str) -> String {
    format!(
        "CREATE ROLE {role} LOGIN NOSUPERUSER NOREPLICATION NOCREATEDB NOCREATEROLE NOBYPASSRLS;
         GRANT USAGE ON SCHEMA public TO {role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {role};
         GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {role};
         GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO {role};
         SET LOCAL ROLE {role};"
    )
}

/// The name of the current role and whether it is a superuser and has
/// `REPLICATION`.
const CURRENT_ROLE_SQL: &str = "
    SELECT current_user::text, r.rolsuper, r.rolreplication FROM pg_roles r WHERE r.rolname = current_user
";

/// The helper writes its WAL record for a login role with the privileges of
/// an application role only: `pg_logical_emit_message` needs no superuser
/// and no `REPLICATION`. The role, its grants and the call share one
/// transaction that is rolled back, so the role never outlives the test.
#[tokio::test]
async fn the_helper_writes_its_wal_record_for_an_application_role() {
    let session = covered().await;
    let client = session.client();
    let role = format!(
        "{}app_{}",
        crate::test_support::database_name_prefix(),
        Uuid::new_v4().simple()
    );
    client
        .batch_execute(&format!("BEGIN; {}", application_role_sql(&role)))
        .await
        .unwrap_or_else(|error| panic!("become the application role: {}", describe(&error)));
    let current = client
        .query_one(CURRENT_ROLE_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("read the current role: {}", describe(&error)));
    let wal_records = commit_waits::explained_wal_records(
        client,
        "the helper as the application role",
        HELPER_SQL,
        &[],
    )
    .await;
    client
        .batch_execute("ROLLBACK")
        .await
        .unwrap_or_else(|error| panic!("roll back: {}", describe(&error)));

    assert_eq!(current.get::<_, String>(0), role);
    assert!(!current.get::<_, bool>(1), "the role is a superuser");
    assert!(!current.get::<_, bool>(2), "the role has REPLICATION");
    assert_eq!(wal_records, 1);
}
