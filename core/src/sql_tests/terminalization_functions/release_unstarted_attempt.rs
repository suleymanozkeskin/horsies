//! The release of an attempt whose child ran no task code,
//! `horsies_release_unstarted_attempt` (migration 1016, with the reclaim
//! delay of migration 1018): one case per answer (`RELEASED_CLAIMED`,
//! `RELEASED_STARTED`, and `NOT_HELD` for a row with the finalizing marker,
//! at another claim generation, at another owner, PENDING, moved, and
//! absent), the workflow node, the reclaim delay, and the refusals.

use super::*;
use crate::worker::retry::RECLAIM_FLOOR;

/// The release. Parameters: `$1` task id, `$2` claim generation, `$3`
/// worker id, `$4` reclaim delay in seconds.
const RELEASE_UNSTARTED_SQL: &str = "
    SELECT outcome
    FROM horsies_release_unstarted_attempt(
        CAST($1 AS uuid), CAST($2 AS timestamptz), CAST($3 AS text),
        CAST($4 AS double precision)
    )
";

/// The RUNNING write of the attempt, as a child sends it. Parameters: `$1`
/// task id, `$2` worker id, `$3` claim generation.
const START_ATTEMPT_SQL: &str = "
    SELECT outcome, miss_reason
    FROM horsies_start_attempt(
        CAST($1 AS uuid), CAST($2 AS text), CAST($3 AS timestamptz),
        4242, 'terminalization-host', 'terminalization-proc'
    )
";

/// The finalizing marker, as a child writes it after its body. Parameters:
/// `$1` task id, `$2` worker id, `$3` claim generation.
const MARK_FINALIZING_SQL: &str = "
    SELECT outcome
    FROM horsies_mark_finalizing(CAST($1 AS uuid), CAST($2 AS text), CAST($3 AS timestamptz))
";

/// Counts one claim of the current attempt at [`generation`], as the claim
/// pass counts it. Parameter `$1` is the task id.
const ONE_ATTEMPT_CLAIM_SQL: &str = "
    UPDATE horsies_tasks
    SET attempt_claims = 1, first_claimed_at = claimed_at
    WHERE id = CAST($1 AS uuid)
";

/// The claim and run fields of the live row, the retry count and the claim
/// count of the attempt. Parameter `$1` is the task id.
const LIVE_STATE_SQL: &str = "
    SELECT status, execution, claimed_at, claimed_by_worker_id, claim_expires_at,
           started_at, worker_pid, worker_hostname, worker_process_name,
           finalizing_at, finalizing_by_worker_id, retry_count, attempt_claims,
           first_claimed_at
    FROM horsies_tasks
    WHERE id = CAST($1 AS uuid)
";

/// The status and start time of the node that links a task. Parameter `$1`
/// is the task id.
const NODE_SQL: &str = "
    SELECT status, started_at FROM horsies_graph_nodes WHERE task_id = CAST($1 AS uuid)
";

/// Puts the node of a task back to ENQUEUED, as before its first start.
/// Parameter `$1` is the task id.
const NODE_ENQUEUED_SQL: &str = "
    UPDATE horsies_graph_nodes SET status = 'ENQUEUED', started_at = NULL
    WHERE task_id = CAST($1 AS uuid)
";

/// The row as a claim leaves it: CLAIMED at the claim generation `$2` by
/// the worker `$3`, with a lease. Parameter `$1` is the task id.
const CLAIM_SQL: &str = "
    UPDATE horsies_tasks
    SET status = 'CLAIMED', claimed_at = CAST($2 AS timestamptz),
        claimed_by_worker_id = CAST($3 AS text),
        claim_expires_at = NOW() + INTERVAL '5 minutes'
    WHERE id = CAST($1 AS uuid)
";

/// The answer of the release of `task_id` at `claimed_at` for `worker_id`,
/// with the reclaim delay `delay_s`.
async fn release(
    session: &Session,
    task_id: Option<Uuid>,
    claimed_at: Option<DateTime<Utc>>,
    worker_id: Option<&str>,
    delay_s: Option<f64>,
) -> Result<Vec<String>, tokio_postgres::Error> {
    let rows = session
        .client()
        .query(
            RELEASE_UNSTARTED_SQL,
            &[&task_id, &claimed_at, &worker_id, &delay_s],
        )
        .await?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// The one answer of the release of `task_id` at [`generation`] for
/// [`WORKER`].
async fn released(session: &Session, task_id: Uuid) -> String {
    released_at(session, task_id, generation(), WORKER).await
}

/// The one answer of the release of `task_id` at `claimed_at` for
/// `worker_id`.
async fn released_at(
    session: &Session,
    task_id: Uuid,
    claimed_at: DateTime<Utc>,
    worker_id: &str,
) -> String {
    let answers = release(
        session,
        Some(task_id),
        Some(claimed_at),
        Some(worker_id),
        Some(RECLAIM_FLOOR.as_secs_f64()),
    )
    .await
    .unwrap_or_else(|error| panic!("release the unstarted attempt: {}", describe(&error)));
    assert_eq!(answers.len(), 1, "one row per call");
    answers[0].clone()
}

/// The answer of the start of `task_id` at `claimed_at` for [`WORKER`]:
/// outcome and miss reason.
async fn started(
    session: &Session,
    task_id: Uuid,
    claimed_at: DateTime<Utc>,
) -> (String, Option<String>) {
    let row = session
        .client()
        .query_one(START_ATTEMPT_SQL, &[&task_id, &WORKER, &claimed_at])
        .await
        .unwrap_or_else(|error| panic!("start the attempt: {}", describe(&error)));
    (row.get(0), row.get(1))
}

/// The state of the live row of `task_id`, as [`LIVE_STATE_SQL`] reads it.
async fn live_state(session: &Session, task_id: Uuid) -> Row {
    session
        .client()
        .query_one(LIVE_STATE_SQL, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read the live row: {}", describe(&error)))
}

/// The number of attempt rows of `task_id`.
async fn attempt_rows(session: &Session, task_id: Uuid) -> usize {
    session
        .client()
        .query(LIVE_ATTEMPTS_SQL, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read the attempts: {}", describe(&error)))
        .len()
}

/// The status and start time of the node of `task_id`.
async fn node_of(session: &Session, task_id: Uuid) -> (String, Option<DateTime<Utc>>) {
    let row = session
        .client()
        .query_one(NODE_SQL, &[&task_id])
        .await
        .unwrap_or_else(|error| panic!("read the node: {}", describe(&error)));
    (row.get(0), row.get(1))
}

/// Asserts that the live row of `task_id` is PENDING in the class
/// `execution` with every claim and run field cleared, with `retry_count`,
/// one claim of the attempt at [`generation`], and `attempts` attempt rows.
async fn assert_back_in_the_queue(
    session: &Session,
    task_id: Uuid,
    execution: &str,
    retry_count: i32,
    attempts: usize,
) {
    let row = live_state(session, task_id).await;
    assert_eq!(row.get::<_, String>("status"), "PENDING");
    assert_eq!(row.get::<_, String>("execution"), execution);
    for cleared in [
        "claimed_at",
        "claim_expires_at",
        "started_at",
        "finalizing_at",
    ] {
        assert_eq!(
            row.get::<_, Option<DateTime<Utc>>>(cleared),
            None,
            "{cleared} is not cleared"
        );
    }
    for cleared in [
        "claimed_by_worker_id",
        "worker_hostname",
        "worker_process_name",
        "finalizing_by_worker_id",
    ] {
        assert_eq!(
            row.get::<_, Option<String>>(cleared),
            None,
            "{cleared} is not cleared"
        );
    }
    assert_eq!(row.get::<_, Option<i32>>("worker_pid"), None);
    assert_eq!(row.get::<_, i32>("retry_count"), retry_count);
    assert_eq!(row.get::<_, Option<i32>>("attempt_claims"), Some(1));
    assert_eq!(
        row.get::<_, Option<DateTime<Utc>>>("first_claimed_at"),
        Some(generation())
    );
    assert_eq!(attempt_rows(session, task_id).await, attempts);
}

/// The live row of `task_id` as one comparable text, for the cases that
/// must not touch it.
async fn row_text(session: &Session, task_id: Uuid) -> String {
    let row = session
        .client()
        .query_one(
            "SELECT to_jsonb(t)::text FROM horsies_tasks t WHERE id = CAST($1 AS uuid)",
            &[&task_id],
        )
        .await
        .unwrap_or_else(|error| panic!("read the live row: {}", describe(&error)));
    row.get(0)
}

/// A CLAIMED row of this claim (the start did not commit) goes back to the
/// queue: RELEASED_CLAIMED, no attempt row, the retry count and the claim
/// count kept.
#[tokio::test]
async fn a_claimed_row_of_this_claim_is_released_claimed() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    let _counted = run(
        &session,
        "count the claim",
        ONE_ATTEMPT_CLAIM_SQL,
        &[&task_id],
    )
    .await;

    assert_eq!(released(&session, task_id).await, "RELEASED_CLAIMED");
    assert_back_in_the_queue(&session, task_id, "ISOLATED", 0, 0).await;
}

/// After a committed start (its reply lost), the RUNNING row of this claim
/// goes back to the queue: RELEASED_STARTED, no attempt row is written, and
/// the retry count of an earlier failed attempt stays as it was.
#[tokio::test]
async fn a_started_row_of_this_claim_is_released_started() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    requeued_after_failed_attempt(&session, task_id, ATTEMPT_ONE_REASON).await;
    let _counted = run(
        &session,
        "count the claim",
        ONE_ATTEMPT_CLAIM_SQL,
        &[&task_id],
    )
    .await;
    assert_eq!(
        started(&session, task_id, generation()).await,
        ("STARTED".to_owned(), None)
    );

    assert_eq!(released(&session, task_id).await, "RELEASED_STARTED");
    assert_back_in_the_queue(&session, task_id, "ISOLATED", 1, 1).await;
}

/// Moves the row `$1` to the execution class `$2`.
const EXECUTION_SQL: &str = "
    UPDATE horsies_tasks SET execution = CAST($2 AS text) WHERE id = CAST($1 AS uuid)
";

/// The release keeps the class of the row, from CLAIMED and from RUNNING:
/// a row of `SHARED_ASYNC` or `SHARED_THREAD` goes back to the queue of its
/// own class, never to `ISOLATED`.
#[tokio::test]
async fn the_release_keeps_the_class_of_the_row() {
    let session = covered().await;
    for (execution, committed_start) in [
        ("SHARED_ASYNC", false),
        ("SHARED_ASYNC", true),
        ("SHARED_THREAD", false),
        ("SHARED_THREAD", true),
    ] {
        let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
        let _moved = run(
            &session,
            "move the row to its class",
            EXECUTION_SQL,
            &[&task_id, &execution],
        )
        .await;
        let _counted = run(
            &session,
            "count the claim",
            ONE_ATTEMPT_CLAIM_SQL,
            &[&task_id],
        )
        .await;
        let answer = match committed_start {
            true => {
                assert_eq!(
                    started(&session, task_id, generation()).await,
                    ("STARTED".to_owned(), None)
                );
                "RELEASED_STARTED"
            }
            false => "RELEASED_CLAIMED",
        };

        assert_eq!(released(&session, task_id).await, answer, "{execution}");
        assert_back_in_the_queue(&session, task_id, execution, 0, 0).await;
    }
}

/// A workflow task released after a committed start keeps its node RUNNING
/// with the start time of that start; the next start of the task (a later
/// claim) accepts the RUNNING node and keeps that first start time.
#[tokio::test]
async fn a_started_workflow_task_keeps_its_node_running_for_the_next_start() {
    let session = covered().await;
    let task_id = workflow_task(&session).await;
    let _enqueued = run(&session, "enqueue the node", NODE_ENQUEUED_SQL, &[&task_id]).await;
    let _claimed = run(
        &session,
        "claim the task",
        CLAIM_SQL,
        &[&task_id, &generation(), &WORKER],
    )
    .await;
    let _counted = run(
        &session,
        "count the claim",
        ONE_ATTEMPT_CLAIM_SQL,
        &[&task_id],
    )
    .await;
    assert_eq!(
        started(&session, task_id, generation()).await,
        ("STARTED".to_owned(), None)
    );
    let (node_status, first_start) = node_of(&session, task_id).await;
    assert_eq!(node_status, "RUNNING");
    assert!(
        first_start.is_some(),
        "the start writes the node start time"
    );

    assert_eq!(released(&session, task_id).await, "RELEASED_STARTED");
    assert_back_in_the_queue(&session, task_id, "ISOLATED", 0, 0).await;
    assert_eq!(
        node_of(&session, task_id).await,
        ("RUNNING".to_owned(), first_start)
    );

    let later = generation() + chrono::Duration::seconds(5);
    let _claimed = run(
        &session,
        "claim the task again",
        CLAIM_SQL,
        &[&task_id, &later, &WORKER],
    )
    .await;
    assert_eq!(
        started(&session, task_id, later).await,
        ("STARTED".to_owned(), None)
    );
    assert_eq!(
        node_of(&session, task_id).await,
        ("RUNNING".to_owned(), first_start)
    );
}

/// A RUNNING row of this claim with the finalizing marker ran its body: it
/// is never released (NOT_HELD), and the row is not touched.
#[tokio::test]
async fn a_row_with_the_finalizing_marker_is_not_held() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    assert_eq!(
        started(&session, task_id, generation()).await,
        ("STARTED".to_owned(), None)
    );
    let marked: String = session
        .client()
        .query_one(MARK_FINALIZING_SQL, &[&task_id, &WORKER, &generation()])
        .await
        .unwrap_or_else(|error| panic!("mark the row finalizing: {}", describe(&error)))
        .get(0);
    assert_eq!(marked, "MARKED");
    let before = row_text(&session, task_id).await;

    assert_eq!(released(&session, task_id).await, "NOT_HELD");
    assert_eq!(row_text(&session, task_id).await, before);
}

/// A row of this worker at another claim generation, CLAIMED or RUNNING,
/// is not held: a later claim is never released by an earlier dispatch.
#[tokio::test]
async fn a_row_at_another_claim_generation_is_not_held() {
    let session = covered().await;
    for status in ["CLAIMED", "RUNNING"] {
        let task_id = seed(&session, &Seed::claimed_by_this_worker(status, "PLAIN")).await;
        let before = row_text(&session, task_id).await;
        let earlier = generation() - chrono::Duration::seconds(1);

        assert_eq!(
            released_at(&session, task_id, earlier, WORKER).await,
            "NOT_HELD",
            "{status}"
        );
        assert_eq!(row_text(&session, task_id).await, before, "{status}");
    }
}

/// A row of another owner at the same claim generation, CLAIMED or
/// RUNNING, is not held.
#[tokio::test]
async fn a_row_of_another_owner_is_not_held() {
    let session = covered().await;
    for status in ["CLAIMED", "RUNNING"] {
        let task_id = seed(&session, &Seed::claimed_by_this_worker(status, "PLAIN")).await;
        let before = row_text(&session, task_id).await;

        assert_eq!(
            released_at(&session, task_id, generation(), OTHER_WORKER).await,
            "NOT_HELD",
            "{status}"
        );
        assert_eq!(row_text(&session, task_id).await, before, "{status}");
    }
}

/// A PENDING row (recovery put it back, or an earlier send of the same
/// release applied) is not held.
#[tokio::test]
async fn a_pending_row_is_not_held() {
    let session = covered().await;
    let task_id = seed(
        &session,
        &Seed {
            status: "PENDING",
            worker_id: None,
            claimed_at: None,
            task_origin: "PLAIN",
        },
    )
    .await;
    let before = row_text(&session, task_id).await;

    assert_eq!(released(&session, task_id).await, "NOT_HELD");
    assert_eq!(row_text(&session, task_id).await, before);
}

/// The same release sent again after the first one applied (its reply
/// lost) answers NOT_HELD.
#[tokio::test]
async fn the_release_sent_again_after_it_applied_is_not_held() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    assert_eq!(
        started(&session, task_id, generation()).await,
        ("STARTED".to_owned(), None)
    );
    assert_eq!(released(&session, task_id).await, "RELEASED_STARTED");

    assert_eq!(released(&session, task_id).await, "NOT_HELD");
}

/// A task moved to history (an operator cancel of the RUNNING row) and a
/// task with no row at all are not held; the history row is not touched.
#[tokio::test]
async fn a_moved_row_and_an_absent_row_are_not_held() {
    let session = covered().await;
    let moved = seed(&session, &Seed::claimed_by_this_worker("RUNNING", "PLAIN")).await;
    let _cancelled = cancel_admin(&session, moved, true).await;

    assert_eq!(released(&session, moved).await, "NOT_HELD");
    assert_eq!(status_of(&session, moved).await, "CANCELLED");
    assert_eq!(released(&session, Uuid::new_v4()).await, "NOT_HELD");
}

/// One refused call: the name of the NULL argument, then the task id, the
/// claim generation, the worker id and the reclaim delay of the call.
type NullArgumentCase = (
    &'static str,
    Option<Uuid>,
    Option<DateTime<Utc>>,
    Option<&'static str>,
    Option<f64>,
);

/// Each NULL argument is refused (22023) and the row keeps its state.
#[tokio::test]
async fn a_null_argument_is_refused() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    let delay = Some(RECLAIM_FLOOR.as_secs_f64());
    let cases: [NullArgumentCase; 4] = [
        ("task id", None, Some(generation()), Some(WORKER), delay),
        ("claim generation", Some(task_id), None, Some(WORKER), delay),
        ("worker id", Some(task_id), Some(generation()), None, delay),
        (
            "reclaim delay",
            Some(task_id),
            Some(generation()),
            Some(WORKER),
            None,
        ),
    ];
    for (case, task, claimed_at, worker_id, delay_s) in cases {
        let refused = release(&session, task, claimed_at, worker_id, delay_s).await;
        let error = refused.expect_err(case);
        assert_eq!(
            error.code(),
            Some(&SqlState::INVALID_PARAMETER_VALUE),
            "{case}: {}",
            describe(&error)
        );
        assert_refused(Err::<(), _>(error), "every argument is required", case);
    }
    assert_eq!(status_of(&session, task_id).await, "CLAIMED");
}

/// A reclaim delay that is negative, infinite or NaN is refused (22023), and
/// the row keeps its state.
#[tokio::test]
async fn a_reclaim_delay_that_is_not_finite_and_non_negative_is_refused() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    for delay_s in [-1.0, f64::INFINITY, f64::NAN] {
        let refused = release(
            &session,
            Some(task_id),
            Some(generation()),
            Some(WORKER),
            Some(delay_s),
        )
        .await;
        let error = refused.expect_err("a delay outside the bounds is refused");
        assert_eq!(
            error.code(),
            Some(&SqlState::INVALID_PARAMETER_VALUE),
            "{delay_s}: {}",
            describe(&error)
        );
        assert_refused(
            Err::<(), _>(error),
            "the reclaim delay is not a finite, non-negative value",
            "delay",
        );
    }
    assert_eq!(status_of(&session, task_id).await, "CLAIMED");
}

/// Moves the row `$1` to the queue `$2`, enqueued an hour ago.
const QUEUE_SQL: &str = "
    UPDATE horsies_tasks
    SET queue_name = CAST($2 AS text), enqueued_at = NOW() - INTERVAL '1 hour'
    WHERE id = CAST($1 AS uuid)
";

/// The queue order time and the earliest next claim of the row `$1`, and the
/// time of the database.
const DUE_SQL: &str = "
    SELECT enqueued_at, next_retry_at, clock_timestamp() AS now
    FROM horsies_tasks WHERE id = CAST($1 AS uuid)
";

/// One claim pass of [`OTHER_WORKER`] on the queue `$1`: one ISOLATED row
/// at most. Returns the ids of the rows it claimed.
const CLAIM_PASS_SQL: &str = r#"
    SELECT id FROM horsies_claim(
        'someone-else', jsonb_build_array(CAST($1 AS text)), '{}'::jsonb, '{}'::jsonb, FALSE,
        '{"ISOLATED": 1}'::jsonb, '{"ISOLATED": "ISOLATED"}'::jsonb, 0, 1, 1, NULL, 60000,
        '[]'::jsonb, ARRAY[]::text[], '{}'::jsonb, ARRAY[]::uuid[]
    )
    WHERE row_kind = 'CLAIMED'
"#;

/// The ids that one claim pass on `queue` claims.
async fn claimed_on(session: &Session, queue: &str) -> Vec<Uuid> {
    session
        .client()
        .query(CLAIM_PASS_SQL, &[&queue])
        .await
        .unwrap_or_else(|error| panic!("run a claim pass: {}", describe(&error)))
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A released row is not claimed before its reclaim delay: the release sets
/// `next_retry_at` to the delay after its own time and keeps `enqueued_at`,
/// so the row keeps its place in the queue order. A claim pass inside the
/// delay takes nothing; with no delay the same pass takes the row.
#[tokio::test]
async fn a_released_row_waits_for_its_reclaim_delay() {
    let session = covered().await;
    let queue = format!("reclaim-{}", &Uuid::new_v4().simple().to_string()[..12]);
    let held_back = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    let _queued = run(&session, "move the row", QUEUE_SQL, &[&held_back, &queue]).await;
    let before: DateTime<Utc> = session
        .client()
        .query_one(DUE_SQL, &[&held_back])
        .await
        .unwrap_or_else(|error| panic!("read the due time: {}", describe(&error)))
        .get(0);
    let delay_s = 30.0;

    let answers = release(
        &session,
        Some(held_back),
        Some(generation()),
        Some(WORKER),
        Some(delay_s),
    )
    .await
    .unwrap_or_else(|error| panic!("release: {}", describe(&error)));
    assert_eq!(answers, ["RELEASED_CLAIMED"]);

    let due = session
        .client()
        .query_one(DUE_SQL, &[&held_back])
        .await
        .unwrap_or_else(|error| panic!("read the due time: {}", describe(&error)));
    let enqueued_at: DateTime<Utc> = due.get(0);
    let next_claim: Option<DateTime<Utc>> = due.get(1);
    let now: DateTime<Utc> = due.get(2);
    assert_eq!(enqueued_at, before, "the queue order is kept");
    let next_claim = next_claim.expect("the release sets the earliest next claim");
    assert!(
        next_claim > now + chrono::Duration::seconds(25),
        "the next claim waits for the delay: {next_claim} at {now}"
    );
    assert_eq!(claimed_on(&session, &queue).await, Vec::<Uuid>::new());

    let at_once = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", "PLAIN")).await;
    let _queued = run(&session, "move the row", QUEUE_SQL, &[&at_once, &queue]).await;
    let answers = release(
        &session,
        Some(at_once),
        Some(generation()),
        Some(WORKER),
        Some(0.0),
    )
    .await
    .unwrap_or_else(|error| panic!("release: {}", describe(&error)));
    assert_eq!(answers, ["RELEASED_CLAIMED"]);
    assert_eq!(claimed_on(&session, &queue).await, vec![at_once]);
}
