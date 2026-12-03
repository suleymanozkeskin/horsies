//! The charge of a start that the database refused for good,
//! `horsies_charge_refused_start`, and the claimed-row rule `CHARGE` of
//! `horsies_finish_failed_attempt` (migration 1018): a CLAIMED row of this
//! claim charged with no retry and with a retry, a RUNNING row charged with
//! the identity of its start, a workflow task, the misses (another claim
//! generation, another owner), the replays, and the refusals.

use super::*;

/// The error code of the charge.
const START_REFUSED: &str = "START_REFUSED";

/// The message of the attempt of the charge.
const REFUSED_MESSAGE: &str = "the start was refused";

/// The identity of the worker that holds the claim, as the worker sends it.
const HOLDER_HOST: &str = "holder-host";
const HOLDER_PID: i32 = 777;
const HOLDER_PROCESS: &str = "worker-777";

/// The charge, with no placement observed. Parameters: `$1` task id, `$2`
/// worker id, `$3` claim generation, `$4` retry kind, `$5` expected retry
/// count, `$6` retry delay in seconds, `$7` retry placement, `$8` worker
/// hostname, `$9` worker pid, `$10` worker process name.
const CHARGE_SQL: &str = "
    SELECT outcome, observed_status, retry_count, next_retry_at, task_origin,
           node_has_dependents
    FROM horsies_charge_refused_start(
        CAST($1 AS uuid), CAST($2 AS text), CAST($3 AS timestamptz),
        CAST($4 AS text), CAST($5 AS integer), CAST($6 AS double precision), CAST($7 AS text),
        '{\"err\": 3}', 'START_REFUSED', NULL, 'the start was refused', 'the start was refused',
        'NOT_OBSERVED', NULL,
        CAST($8 AS text), CAST($9 AS integer), CAST($10 AS text)
    )
";

/// `horsies_finish_failed_attempt` under the rule `CHARGE`, with no retry.
/// Parameters: `$1` task id, `$2` worker id, `$3` claim generation.
const FINISH_CHARGE_SQL: &str = "
    SELECT outcome
    FROM horsies_finish_failed_attempt(
        CAST($1 AS uuid), CAST($2 AS text), CAST($3 AS timestamptz),
        'NONE', NULL, NULL, NULL, '{\"err\": 3}', 'START_REFUSED', NULL,
        'FAILED', 'the start was refused', 'the start was refused', 'CHARGE', TRUE,
        'NOT_OBSERVED', NULL
    )
";

/// `horsies_finish_failed_attempt` under the rule `CHARGE`, with a retry
/// that expects the retry count `$4`. Parameters: `$1` task id, `$2` worker
/// id, `$3` claim generation, `$4` expected retry count.
const FINISH_RETRY_CHARGE_SQL: &str = "
    SELECT outcome
    FROM horsies_finish_failed_attempt(
        CAST($1 AS uuid), CAST($2 AS text), CAST($3 AS timestamptz),
        'RETRY', CAST($4 AS integer), 1.0, 'SAME_CLASS', '{\"err\": 3}', 'START_REFUSED', NULL,
        'FAILED', 'the start was refused', 'the start was refused', 'CHARGE', TRUE,
        'NOT_OBSERVED', NULL
    )
";

/// Clears the worker identity of the row `$1`, as a claim leaves it.
const CLEAR_IDENTITY_SQL: &str = "
    UPDATE horsies_tasks
    SET worker_pid = NULL, worker_hostname = NULL, worker_process_name = NULL, started_at = NULL
    WHERE id = CAST($1 AS uuid)
";

/// Counts one claim of the current attempt at the claim generation of the
/// row `$1`.
const ONE_CLAIM_SQL: &str = "
    UPDATE horsies_tasks
    SET attempt_claims = 1, first_claimed_at = claimed_at
    WHERE id = CAST($1 AS uuid)
";

/// The attempt row of attempt `$2` of the task `$1`.
const ATTEMPT_ROW_SQL: &str = "
    SELECT outcome, will_retry, error_code, error_message, worker_id, worker_hostname,
           worker_pid, worker_process_name, started_at, finished_at
    FROM horsies_task_attempts
    WHERE task_id = CAST($1 AS uuid) AND attempt = $2
";

/// The live row of `$1` after a retry, with the time of the database.
const RETRIED_ROW_SQL: &str = "
    SELECT status, retry_count, next_retry_at, enqueued_at, claimed_at, claimed_by_worker_id,
           worker_hostname, worker_pid, worker_process_name, attempt_claims, clock_timestamp()
    FROM horsies_tasks
    WHERE id = CAST($1 AS uuid)
";

/// The error code of the history row of `$1`.
const HISTORY_CODE_SQL: &str = "
    SELECT error_code, terminalization_kind FROM horsies_task_history WHERE task_id = CAST($1 AS uuid)
";

/// The retry of a charge: the kind, the expected retry count, the delay and
/// the placement.
#[derive(Clone, Copy)]
enum ChargeRetry {
    NoRetry,
    /// A retry of a row at retry count 0.
    After {
        delay_s: f64,
    },
    /// A retry that expects the retry count `expected`.
    AtRetryCount {
        expected: i32,
        delay_s: f64,
    },
}

/// The one row of a charge of `task_id` at `claimed_at` by `worker_id`.
async fn charge_at(
    session: &Session,
    task_id: Uuid,
    worker_id: &str,
    claimed_at: DateTime<Utc>,
    retry: ChargeRetry,
) -> Row {
    let (kind, count, delay, placement): (&str, Option<i32>, Option<f64>, Option<&str>) =
        match retry {
            ChargeRetry::NoRetry => ("NONE", None, None, None),
            ChargeRetry::After { delay_s } => ("RETRY", Some(0), Some(delay_s), Some("SAME_CLASS")),
            ChargeRetry::AtRetryCount { expected, delay_s } => {
                ("RETRY", Some(expected), Some(delay_s), Some("SAME_CLASS"))
            }
        };
    let mut rows = session
        .client()
        .query(
            CHARGE_SQL,
            &[
                &task_id,
                &worker_id,
                &claimed_at,
                &kind,
                &count,
                &delay,
                &placement,
                &HOLDER_HOST,
                &HOLDER_PID,
                &HOLDER_PROCESS,
            ],
        )
        .await
        .unwrap_or_else(|error| panic!("charge the refused start: {}", describe(&error)));
    assert_eq!(rows.len(), 1, "one row per call");
    rows.remove(0)
}

/// The one row of a charge of `task_id` at [`generation`] by [`WORKER`].
async fn charge(session: &Session, task_id: Uuid, retry: ChargeRetry) -> Row {
    charge_at(session, task_id, WORKER, generation(), retry).await
}

/// A CLAIMED row of [`WORKER`] at [`generation`], as a claim leaves it: no
/// worker identity, no start time, one claim counted.
async fn claimed_row(session: &Session, task_origin: &'static str) -> Uuid {
    let task_id = seed(
        session,
        &Seed::claimed_by_this_worker("CLAIMED", task_origin),
    )
    .await;
    let _cleared = run(
        session,
        "clear the identity",
        CLEAR_IDENTITY_SQL,
        &[&task_id],
    )
    .await;
    let _counted = run(session, "count the claim", ONE_CLAIM_SQL, &[&task_id]).await;
    task_id
}

/// The attempt row `attempt` of `task_id`.
async fn attempt_row(session: &Session, task_id: Uuid, attempt: i32) -> Row {
    session
        .client()
        .query_one(ATTEMPT_ROW_SQL, &[&task_id, &attempt])
        .await
        .unwrap_or_else(|error| panic!("read the attempt row: {}", describe(&error)))
}

/// The live row of `task_id` as one comparable text.
async fn row_text(session: &Session, task_id: Uuid) -> String {
    session
        .client()
        .query_one(
            "SELECT to_jsonb(t)::text FROM horsies_tasks t WHERE id = CAST($1 AS uuid)",
            &[&task_id],
        )
        .await
        .unwrap_or_else(|error| panic!("read the live row: {}", describe(&error)))
        .get(0)
}

/// A CLAIMED row of this claim, charged with no retry: the terminal failure
/// `START_REFUSED` (FAIL_RUNNING), one FAILED attempt, observed CLAIMED.
#[tokio::test]
async fn a_claimed_row_with_no_retry_is_charged_and_fails() {
    let session = covered().await;
    let task_id = claimed_row(&session, "PLAIN").await;

    let row = charge(&session, task_id, ChargeRetry::NoRetry).await;

    assert_eq!(row.get::<_, String>("outcome"), "APPLIED");
    assert_eq!(row.get::<_, String>("observed_status"), "CLAIMED");
    assert_eq!(
        row.get::<_, Option<String>>("task_origin").as_deref(),
        Some("PLAIN")
    );
    assert_eq!(status_of(&session, task_id).await, "FAILED");
    let history = session
        .client()
        .query_one(HISTORY_CODE_SQL, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read the history row: {}", describe(&error)));
    assert_eq!(
        history.get::<_, Option<String>>(0).as_deref(),
        Some(START_REFUSED)
    );
    assert_eq!(history.get::<_, String>(1), "FAIL_RUNNING");
    assert_eq!(
        attempt_history(&session, task_id).await,
        vec![(1, "FAILED".to_owned(), Some(REFUSED_MESSAGE.to_owned()))]
    );
}

/// A CLAIMED row of this claim, charged with a retry: RETRY_SCHEDULED, the
/// row PENDING with retry count 1, not claimed before the delay (its
/// `next_retry_at` and `enqueued_at`), the claim and identity cleared. The
/// attempt row records the identity of the holder, `START_REFUSED`, and a
/// start time equal to its end (no start was written).
#[tokio::test]
async fn a_claimed_row_with_a_retry_is_charged_and_waits_for_the_backoff() {
    let session = covered().await;
    let task_id = claimed_row(&session, "PLAIN").await;
    let delay_s = 30.0;

    let row = charge(&session, task_id, ChargeRetry::After { delay_s }).await;

    assert_eq!(row.get::<_, String>("outcome"), "RETRY_SCHEDULED");
    assert_eq!(row.get::<_, String>("observed_status"), "CLAIMED");
    assert_eq!(row.get::<_, Option<i32>>("retry_count"), Some(1));
    let live = session
        .client()
        .query_one(RETRIED_ROW_SQL, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read the live row: {}", describe(&error)));
    assert_eq!(live.get::<_, String>("status"), "PENDING");
    assert_eq!(live.get::<_, i32>("retry_count"), 1);
    let next_retry_at: DateTime<Utc> = live.get::<_, Option<DateTime<Utc>>>(2).expect("set");
    let now: DateTime<Utc> = live.get(10);
    assert!(
        next_retry_at > now + chrono::Duration::seconds(25),
        "{next_retry_at} at {now}"
    );
    assert_eq!(live.get::<_, DateTime<Utc>>("enqueued_at"), next_retry_at);
    assert_eq!(live.get::<_, Option<DateTime<Utc>>>("claimed_at"), None);
    assert_eq!(live.get::<_, Option<String>>("claimed_by_worker_id"), None);
    assert_eq!(live.get::<_, Option<String>>("worker_hostname"), None);
    assert_eq!(live.get::<_, Option<i32>>("worker_pid"), None);
    assert_eq!(live.get::<_, Option<i32>>("attempt_claims"), Some(0));
    let attempt = attempt_row(&session, task_id, 1).await;
    assert_eq!(attempt.get::<_, String>("outcome"), "FAILED");
    assert!(attempt.get::<_, bool>("will_retry"));
    assert_eq!(
        attempt.get::<_, Option<String>>("error_code").as_deref(),
        Some(START_REFUSED)
    );
    assert_eq!(
        attempt.get::<_, Option<String>>("error_message").as_deref(),
        Some(REFUSED_MESSAGE)
    );
    assert_eq!(attempt.get::<_, String>("worker_id"), WORKER);
    assert_eq!(attempt.get::<_, String>("worker_hostname"), HOLDER_HOST);
    assert_eq!(attempt.get::<_, i32>("worker_pid"), HOLDER_PID);
    assert_eq!(
        attempt.get::<_, String>("worker_process_name"),
        HOLDER_PROCESS
    );
    assert_eq!(
        attempt.get::<_, DateTime<Utc>>("started_at"),
        attempt.get::<_, DateTime<Utc>>("finished_at")
    );
}

/// A RUNNING row of this claim (the start committed and its answer did not
/// decode) is charged as RUNNING: its attempt row keeps the identity of its
/// start, not the holder's.
#[tokio::test]
async fn a_running_row_is_charged_with_the_identity_of_its_start() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", "PLAIN")).await;

    let row = charge(&session, task_id, ChargeRetry::After { delay_s: 1.0 }).await;

    assert_eq!(row.get::<_, String>("outcome"), "RETRY_SCHEDULED");
    assert_eq!(row.get::<_, String>("observed_status"), "RUNNING");
    let attempt = attempt_row(&session, task_id, 1).await;
    assert_eq!(
        attempt.get::<_, String>("worker_hostname"),
        "terminalization-host"
    );
    assert_eq!(attempt.get::<_, i32>("worker_pid"), 4242);
    assert_eq!(
        attempt.get::<_, String>("worker_process_name"),
        "terminalization-proc"
    );
}

/// Moves the row `$1` to CLAIMED with its node ENQUEUED, as a claim of a
/// workflow task leaves them before its start.
const WORKFLOW_CLAIMED_SQL: &str = "
    WITH task AS (
        UPDATE horsies_tasks
        SET status = 'CLAIMED', started_at = NULL, worker_pid = NULL, worker_hostname = NULL,
            worker_process_name = NULL, claim_expires_at = NOW() + INTERVAL '5 minutes'
        WHERE id = CAST($1 AS uuid)
        RETURNING id
    )
    UPDATE horsies_graph_nodes SET status = 'ENQUEUED', started_at = NULL
    WHERE task_id = (SELECT id FROM task)
";

/// A CLAIMED workflow task of this claim, charged with no retry: the
/// terminal failure owes phase 2 (the node facts are returned), and the task
/// is FAILED in history.
#[tokio::test]
async fn a_claimed_workflow_task_is_charged_and_owes_phase_two() {
    let session = covered().await;
    let task_id = workflow_task(&session).await;
    let _claimed = run(
        &session,
        "move the task and its node back before the start",
        WORKFLOW_CLAIMED_SQL,
        &[&task_id],
    )
    .await;

    let row = charge(&session, task_id, ChargeRetry::NoRetry).await;

    assert_eq!(row.get::<_, String>("outcome"), "APPLIED");
    assert_eq!(row.get::<_, String>("observed_status"), "CLAIMED");
    assert_eq!(
        row.get::<_, Option<String>>("task_origin").as_deref(),
        Some("GRAPH_NODE")
    );
    assert!(row.get::<_, Option<bool>>("node_has_dependents").is_some());
    assert_eq!(status_of(&session, task_id).await, "FAILED");
}

/// A row of this worker at another claim generation, and a row of another
/// owner, are misses: nothing is written, the identity included.
#[tokio::test]
async fn a_row_of_another_claim_is_not_charged() {
    let session = covered().await;
    let earlier = generation() - chrono::Duration::seconds(1);
    for (case, worker_id, claimed_at) in [
        ("another claim generation", WORKER, earlier),
        ("another owner", OTHER_WORKER, generation()),
    ] {
        let task_id = claimed_row(&session, "PLAIN").await;
        let before = row_text(&session, task_id).await;

        let row = charge_at(
            &session,
            task_id,
            worker_id,
            claimed_at,
            ChargeRetry::NoRetry,
        )
        .await;

        assert_eq!(row.get::<_, String>("outcome"), "LOST_CLAIM", "{case}");
        assert_eq!(row_text(&session, task_id).await, before, "{case}");
        assert_eq!(
            attempt_history(&session, task_id).await,
            Vec::new(),
            "{case}"
        );
    }
}

/// A retry charge that expects another retry count is a miss, and it
/// writes nothing: the identity write has the fence of the charge, so the
/// CLAIMED row keeps no identity, and no attempt row is written.
#[tokio::test]
async fn a_retry_charge_at_another_retry_count_writes_no_identity() {
    let session = covered().await;
    let task_id = claimed_row(&session, "PLAIN").await;
    let before = row_text(&session, task_id).await;

    let row = charge(
        &session,
        task_id,
        ChargeRetry::AtRetryCount {
            expected: 5,
            delay_s: 1.0,
        },
    )
    .await;

    assert_eq!(row.get::<_, String>("outcome"), "SOURCE_STATE_CONFLICT");
    assert_eq!(row_text(&session, task_id).await, before);
    assert_eq!(attempt_history(&session, task_id).await, Vec::new());
}

/// The charge sent again after it applied answers its replay: ALREADY_APPLIED
/// after a terminal failure, LOST_CLAIM after a retry (the retry ended the
/// claim generation). Nothing more is written.
#[tokio::test]
async fn the_charge_sent_again_answers_its_replay() {
    let session = covered().await;
    let failed = claimed_row(&session, "PLAIN").await;
    let first = charge(&session, failed, ChargeRetry::NoRetry).await;
    assert_eq!(first.get::<_, String>("outcome"), "APPLIED");
    let again = charge(&session, failed, ChargeRetry::NoRetry).await;
    assert_eq!(again.get::<_, String>("outcome"), "ALREADY_APPLIED");

    let retried = claimed_row(&session, "PLAIN").await;
    let first = charge(&session, retried, ChargeRetry::After { delay_s: 1.0 }).await;
    assert_eq!(first.get::<_, String>("outcome"), "RETRY_SCHEDULED");
    let before = row_text(&session, retried).await;
    let again = charge(&session, retried, ChargeRetry::After { delay_s: 1.0 }).await;
    assert_eq!(again.get::<_, String>("outcome"), "LOST_CLAIM");
    assert_eq!(row_text(&session, retried).await, before);
    assert_eq!(attempt_history(&session, retried).await.len(), 1);
}

/// A NULL identity is refused (22023); the row keeps its state.
#[tokio::test]
async fn a_null_identity_is_refused() {
    let session = covered().await;
    let task_id = claimed_row(&session, "PLAIN").await;
    let before = row_text(&session, task_id).await;
    let no_host: Option<&str> = None;
    let refused = session
        .client()
        .query(
            CHARGE_SQL,
            &[
                &task_id,
                &WORKER,
                &generation(),
                &"NONE",
                &None::<i32>,
                &None::<f64>,
                &None::<&str>,
                &no_host,
                &HOLDER_PID,
                &HOLDER_PROCESS,
            ],
        )
        .await;
    let error = refused.expect_err("a NULL identity is refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INVALID_PARAMETER_VALUE),
        "{}",
        describe(&error)
    );
    assert_refused(
        Err::<(), _>(error),
        "worker identity are required",
        "NULL host",
    );
    assert_eq!(row_text(&session, task_id).await, before);
}

/// The rule `CHARGE` of `horsies_finish_failed_attempt` on a CLAIMED row
/// with no identity is refused (22023) and writes nothing: such a row is
/// charged through `horsies_charge_refused_start`.
#[tokio::test]
async fn charge_on_a_claimed_row_with_no_identity_is_refused() {
    let session = covered().await;
    let task_id = claimed_row(&session, "PLAIN").await;
    let before = row_text(&session, task_id).await;

    let refused = session
        .client()
        .query(FINISH_CHARGE_SQL, &[&task_id, &WORKER, &generation()])
        .await;

    let error = refused.expect_err("a CLAIMED row with no identity is refused");
    assert_eq!(
        error.code(),
        Some(&SqlState::INVALID_PARAMETER_VALUE),
        "{}",
        describe(&error)
    );
    assert_refused(
        Err::<(), _>(error),
        "is CLAIMED with no worker identity",
        "CHARGE",
    );
    assert_eq!(row_text(&session, task_id).await, before);
    assert_eq!(attempt_history(&session, task_id).await, Vec::new());
}

/// The rule `CHARGE` of `horsies_finish_failed_attempt` with a retry at
/// another retry count, on a CLAIMED row of this claim with no identity, is
/// a miss (`SOURCE_STATE_CONFLICT`), not a refusal, and writes nothing: the
/// row is not charged, so it needs no identity.
#[tokio::test]
async fn charge_at_another_retry_count_on_a_claimed_row_with_no_identity_is_a_miss() {
    let session = covered().await;
    let task_id = claimed_row(&session, "PLAIN").await;
    let before = row_text(&session, task_id).await;
    let another_retry_count: i32 = 5;

    let row = session
        .client()
        .query_one(
            FINISH_RETRY_CHARGE_SQL,
            &[&task_id, &WORKER, &generation(), &another_retry_count],
        )
        .await
        .unwrap_or_else(|error| panic!("charge at another retry count: {}", describe(&error)));

    assert_eq!(row.get::<_, String>("outcome"), "SOURCE_STATE_CONFLICT");
    assert_eq!(row_text(&session, task_id).await, before);
    assert_eq!(attempt_history(&session, task_id).await, Vec::new());
}
