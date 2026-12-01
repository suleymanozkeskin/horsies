//! The read of the claim state of each run of a worker,
//! `horsies_run_claim_states` (migration 1011): one case per state and
//! evidence, the order and the duplicates of the input, and the refusals.

use super::*;

/// The most pairs that one call of `horsies_run_claim_states` takes.
const RUN_CLAIM_STATES_MAX_PAIRS: usize = 1000;

/// The read of the claim states. Parameters: `$1` worker id, `$2` task ids,
/// `$3` claim generations.
const RUN_CLAIM_STATES_SQL: &str = "
    SELECT task_id, claimed_at, state, evidence
    FROM horsies_run_claim_states(
        CAST($1 AS text), CAST($2 AS uuid[]), CAST($3 AS timestamptz[])
    )
";

/// Sets the finalizing marker of the live row, written by its owner.
/// Parameter `$1` is the task id.
const MARK_FINALIZING_SQL: &str = "
    UPDATE horsies_tasks
    SET finalizing_at = NOW(), finalizing_by_worker_id = claimed_by_worker_id
    WHERE id = CAST($1 AS uuid)
";

/// One answer row: the pair, the state and the evidence.
type ClaimStateRow = (Uuid, DateTime<Utc>, String, String);

/// The rows that `horsies_run_claim_states` returns for `worker_id` and
/// `pairs`.
async fn claim_states(
    session: &Session,
    worker_id: Option<&str>,
    pairs: &[(Uuid, DateTime<Utc>)],
) -> Result<Vec<ClaimStateRow>, tokio_postgres::Error> {
    let task_ids: Vec<Uuid> = pairs.iter().map(|(task_id, _)| *task_id).collect();
    let claimed_ats: Vec<DateTime<Utc>> = pairs.iter().map(|(_, claimed_at)| *claimed_at).collect();
    let rows = session
        .client()
        .query(RUN_CLAIM_STATES_SQL, &[&worker_id, &task_ids, &claimed_ats])
        .await?;
    Ok(rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect())
}

/// The state and the evidence of the one pair `(task_id, claimed_at)` for
/// [`WORKER`].
async fn state_of(session: &Session, task_id: Uuid, claimed_at: DateTime<Utc>) -> (String, String) {
    let rows = claim_states(session, Some(WORKER), &[(task_id, claimed_at)])
        .await
        .unwrap_or_else(|error| panic!("read the claim state: {}", describe(&error)));
    assert_eq!(rows.len(), 1, "one row per pair");
    let (row_task_id, row_claimed_at, state, evidence) = rows[0].clone();
    assert_eq!((row_task_id, row_claimed_at), (task_id, claimed_at));
    (state, evidence)
}

/// The pair as `(state, evidence)` text, for the assertions.
fn answer(state: &str, evidence: &str) -> (String, String) {
    (state.to_owned(), evidence.to_owned())
}

/// A claim generation that no seeded row holds.
fn other_generation() -> DateTime<Utc> {
    generation() + chrono::Duration::seconds(1)
}

/// A CLAIMED row of this worker at this claim generation is held and not
/// started.
#[tokio::test]
async fn a_claimed_row_of_this_claim_is_held_not_started() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", false)).await;

    assert_eq!(
        state_of(&session, task_id, generation()).await,
        answer("HELD", "NOT_STARTED")
    );
}

/// A RUNNING row of this worker at this claim generation with no finalizing
/// marker is held and running.
#[tokio::test]
async fn a_running_row_of_this_claim_is_held_running() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;

    assert_eq!(
        state_of(&session, task_id, generation()).await,
        answer("HELD", "RUNNING")
    );
}

/// A RUNNING row of this worker at this claim generation with the
/// finalizing marker is held and finalizing: the marker never makes a held
/// run lost.
#[tokio::test]
async fn a_running_row_with_the_marker_is_held_finalizing() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let marked = run(
        &session,
        "set the finalizing marker",
        MARK_FINALIZING_SQL,
        &[&task_id],
    )
    .await;
    assert_eq!(marked, 1);

    assert_eq!(
        state_of(&session, task_id, generation()).await,
        answer("HELD", "FINALIZING")
    );
}

/// A task that the operator cancelled while this claim ran it: no live
/// row, a CANCEL_ADMIN history row at this claim generation.
#[tokio::test]
async fn a_task_cancelled_at_this_claim_is_cancelled_by_the_operator() {
    let session = covered().await;
    let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let _applied = cancel_admin(&session, task_id, true).await;

    assert_eq!(
        state_of(&session, task_id, generation()).await,
        answer("CANCELLED_BY_OPERATOR", "CANCEL_ADMIN")
    );
}

/// A live row at another claim is lost with the evidence
/// LIVE_AT_OTHER_CLAIM, whatever its status: another owner, another claim
/// generation of this worker (CLAIMED and RUNNING), and a PENDING row that
/// recovery put back.
#[tokio::test]
async fn a_live_row_at_another_claim_is_lost_live_at_other_claim() {
    let session = covered().await;
    let other_owner = seed(
        &session,
        &Seed {
            status: "RUNNING",
            worker_id: Some(OTHER_WORKER),
            claimed_at: Some(generation()),
            is_workflow_task: false,
        },
    )
    .await;
    let claimed_again = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", false)).await;
    let running_again = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let pending = seed(
        &session,
        &Seed {
            status: "PENDING",
            worker_id: None,
            claimed_at: None,
            is_workflow_task: false,
        },
    )
    .await;

    for (case, task_id, claimed_at) in [
        ("another owner", other_owner, generation()),
        (
            "CLAIMED at another generation",
            claimed_again,
            other_generation(),
        ),
        (
            "RUNNING at another generation",
            running_again,
            other_generation(),
        ),
        ("PENDING", pending, generation()),
    ] {
        assert_eq!(
            state_of(&session, task_id, claimed_at).await,
            answer("CLAIM_LOST", "LIVE_AT_OTHER_CLAIM"),
            "{case}"
        );
    }
}

/// A task with no live row whose history row is of another kind, or a
/// CANCEL_ADMIN row of another claim generation, is lost with the evidence
/// IN_HISTORY.
#[tokio::test]
async fn a_task_in_history_of_another_end_is_lost_in_history() {
    let session = covered().await;
    let failed = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    force_terminal(&session, failed, "FAILED", "FAIL_STALE").await;
    let cancelled = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let _applied = cancel_admin(&session, cancelled, true).await;

    for (case, task_id, claimed_at) in [
        ("recovered as FAIL_STALE", failed, generation()),
        (
            "CANCEL_ADMIN at another generation",
            cancelled,
            other_generation(),
        ),
    ] {
        assert_eq!(
            state_of(&session, task_id, claimed_at).await,
            answer("CLAIM_LOST", "IN_HISTORY"),
            "{case}"
        );
    }
}

/// A task with no live row whose history row is an end that only the claim
/// itself writes, at this worker and this claim generation, ended by this
/// claim: its claim was not lost. The same kinds at another claim
/// generation or another worker, and a batch kind at this claim, are lost
/// with the evidence IN_HISTORY.
#[tokio::test]
async fn a_task_that_this_claim_ended_is_ended_by_this_claim() {
    let session = covered().await;
    let mut own_ends = Vec::new();
    for kind in [
        "COMPLETE_LOCKED",
        "COMPLETE_FUSED",
        "FAIL_RUNNING",
        "EXPIRE_CLAIMED",
        "CANCEL_ORPHAN",
        "PAUSE_ABANDON_CLAIM",
        "WORKFLOW_CANCEL_CLAIM",
    ] {
        let task_id = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
        let status = match kind {
            "COMPLETE_LOCKED" | "COMPLETE_FUSED" => "COMPLETED",
            "FAIL_RUNNING" => "FAILED",
            "EXPIRE_CLAIMED" => "EXPIRED",
            _ => "CANCELLED",
        };
        force_terminal(&session, task_id, status, kind).await;
        own_ends.push((kind, task_id));
    }
    let other_owner = seed(
        &session,
        &Seed {
            status: "RUNNING",
            worker_id: Some(OTHER_WORKER),
            claimed_at: Some(generation()),
            is_workflow_task: false,
        },
    )
    .await;
    force_terminal(&session, other_owner, "COMPLETED", "COMPLETE_LOCKED").await;
    let batch = seed(&session, &Seed::claimed_by_this_worker("CLAIMED", false)).await;
    force_terminal(&session, batch, "CANCELLED", "WORKFLOW_CANCEL_CLAIM_BATCH").await;

    for (kind, task_id) in &own_ends {
        assert_eq!(
            state_of(&session, *task_id, generation()).await,
            answer("ENDED_BY_THIS_CLAIM", "IN_HISTORY"),
            "{kind} at this claim"
        );
        assert_eq!(
            state_of(&session, *task_id, other_generation()).await,
            answer("CLAIM_LOST", "IN_HISTORY"),
            "{kind} at another claim generation"
        );
    }
    for (case, task_id) in [
        ("COMPLETE_LOCKED of another worker", other_owner),
        ("WORKFLOW_CANCEL_CLAIM_BATCH at this claim", batch),
    ] {
        assert_eq!(
            state_of(&session, task_id, generation()).await,
            answer("CLAIM_LOST", "IN_HISTORY"),
            "{case}"
        );
    }
}

/// A task with no live row and no history row is lost with the evidence
/// NOT_FOUND.
#[tokio::test]
async fn a_task_in_neither_table_is_lost_not_found() {
    let session = covered().await;

    assert_eq!(
        state_of(&session, Uuid::new_v4(), generation()).await,
        answer("CLAIM_LOST", "NOT_FOUND")
    );
}

/// The read returns one row per distinct pair, in the order of its first
/// position, and no row for empty arrays.
#[tokio::test]
async fn the_read_answers_each_distinct_pair_once_in_input_order() {
    let session = covered().await;
    let running = seed(&session, &Seed::claimed_by_this_worker("RUNNING", false)).await;
    let missing = Uuid::new_v4();

    let rows = claim_states(
        &session,
        Some(WORKER),
        &[
            (missing, generation()),
            (running, generation()),
            (missing, generation()),
            (running, other_generation()),
        ],
    )
    .await
    .unwrap_or_else(|error| panic!("read the claim states: {}", describe(&error)));

    let pairs: Vec<(Uuid, DateTime<Utc>, &str, &str)> = rows
        .iter()
        .map(|(task_id, claimed_at, state, evidence)| {
            (*task_id, *claimed_at, state.as_str(), evidence.as_str())
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            (missing, generation(), "CLAIM_LOST", "NOT_FOUND"),
            (running, generation(), "HELD", "RUNNING"),
            (
                running,
                other_generation(),
                "CLAIM_LOST",
                "LIVE_AT_OTHER_CLAIM"
            ),
        ]
    );
    assert_eq!(
        claim_states(&session, Some(WORKER), &[])
            .await
            .unwrap_or_else(|error| panic!("read no pair: {}", describe(&error))),
        Vec::new()
    );
}

/// The read refuses a NULL or empty worker id, arrays of different lengths,
/// a NULL element and more than its bound of pairs, with
/// invalid_parameter_value.
#[tokio::test]
async fn the_claim_states_read_refuses_malformed_input() {
    let session = covered().await;
    let one_pair = [(Uuid::new_v4(), generation())];
    let no_worker = claim_states(&session, None, &one_pair).await;
    let empty_worker = claim_states(&session, Some(""), &one_pair).await;
    let one_id = vec![Uuid::new_v4()];
    let two_times = vec![generation(), generation()];
    let unequal = session
        .client()
        .query(RUN_CLAIM_STATES_SQL, &[&WORKER, &one_id, &two_times])
        .await;
    let null_time: Vec<Option<DateTime<Utc>>> = vec![None];
    let with_null = session
        .client()
        .query(RUN_CLAIM_STATES_SQL, &[&WORKER, &one_id, &null_time])
        .await;
    let over: Vec<(Uuid, DateTime<Utc>)> = (0..=RUN_CLAIM_STATES_MAX_PAIRS)
        .map(|_| (Uuid::new_v4(), generation()))
        .collect();
    let over_bound = claim_states(&session, Some(WORKER), &over).await;

    for (case, outcome) in [
        ("a NULL worker id", no_worker.map(|_| ())),
        ("an empty worker id", empty_worker.map(|_| ())),
        ("arrays of different lengths", unequal.map(|_| ())),
        ("a NULL claim generation", with_null.map(|_| ())),
        ("more pairs than the bound", over_bound.map(|_| ())),
    ] {
        let error = outcome.expect_err(case);
        assert_eq!(
            error
                .as_db_error()
                .map(|database_error| database_error.code()),
            Some(&SqlState::INVALID_PARAMETER_VALUE),
            "{case}: {}",
            describe(&error)
        );
    }
}
