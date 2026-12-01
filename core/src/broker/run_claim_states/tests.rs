//! The reader of claim states: the decode of each state and evidence, the
//! result contract, the bound, and one read on a database.

use chrono::TimeZone;

use super::*;
use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::sql::{self, TestPool};

const WORKER_ID: &str = "run-claim-states-worker";

/// A URL that no test connects to: the reads that send nothing.
const UNUSED_URL: &str = "postgresql://postgres@127.0.0.1:1/never_connected";

fn generation() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 30, 10, 0, 0)
        .single()
        .expect("a fixed UTC time")
        + chrono::Duration::microseconds(123_456)
}

fn run(task_id: Uuid, claimed_at: DateTime<Utc>) -> RunClaim {
    RunClaim {
        task_id,
        claimed_at,
    }
}

fn answer(run: RunClaim, state: RunClaimState) -> ClaimStateOfRun {
    ClaimStateOfRun { run, state }
}

/// Each state and evidence of the contract decodes into its variant.
#[test]
fn each_state_and_evidence_decodes_into_its_variant() {
    for (state, evidence, expected) in [
        (
            "HELD",
            "NOT_STARTED",
            RunClaimState::Held(HeldPhase::NotStarted),
        ),
        ("HELD", "RUNNING", RunClaimState::Held(HeldPhase::Running)),
        (
            "HELD",
            "FINALIZING",
            RunClaimState::Held(HeldPhase::Finalizing),
        ),
        (
            "ENDED_BY_THIS_CLAIM",
            "IN_HISTORY",
            RunClaimState::EndedByThisClaim,
        ),
        (
            "CANCELLED_BY_OPERATOR",
            "CANCEL_ADMIN",
            RunClaimState::CancelledByOperator,
        ),
        (
            "CLAIM_LOST",
            "LIVE_AT_OTHER_CLAIM",
            RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim),
        ),
        (
            "CLAIM_LOST",
            "IN_HISTORY",
            RunClaimState::ClaimLost(LostEvidence::InHistory),
        ),
        (
            "CLAIM_LOST",
            "NOT_FOUND",
            RunClaimState::ClaimLost(LostEvidence::NotFound),
        ),
    ] {
        assert_eq!(
            parse_claim_state(state, evidence).expect("a pair of the contract"),
            expected,
            "{state} / {evidence}"
        );
    }
}

/// A state or evidence outside the contract, or an evidence of another
/// state, is a row decode error, not a guess.
#[test]
fn an_unknown_state_or_evidence_is_a_decode_error() {
    for (state, evidence) in [
        ("HELD", "IN_HISTORY"),
        ("CLAIM_LOST", "CANCEL_ADMIN"),
        ("CANCELLED_BY_OPERATOR", "NOT_FOUND"),
        ("ENDED_BY_THIS_CLAIM", "NOT_FOUND"),
        ("LOST", "NOT_FOUND"),
        ("held", "running"),
    ] {
        match parse_claim_state(state, evidence) {
            Err(RowDecodeError::Shape { statement, reason }) => {
                assert_eq!(statement, "run_claim_states");
                assert!(reason.contains(state), "{reason}");
            }
            other => panic!("{state} / {evidence}: {other:?}"),
        }
    }
}

/// Answers that are the distinct runs, each once, in the order of their
/// first position, are the result.
#[test]
fn answers_for_the_distinct_runs_in_input_order_are_the_result() {
    let first = run(Uuid::new_v4(), generation());
    let second = run(Uuid::new_v4(), generation());
    let answers = vec![
        answer(first, RunClaimState::Held(HeldPhase::Running)),
        answer(second, RunClaimState::ClaimLost(LostEvidence::NotFound)),
    ];

    assert_eq!(
        answers_for_runs(&[first, second, first], answers.clone()).expect("the contract holds"),
        answers
    );
}

/// A missing answer, an answer out of order and an extra answer each break
/// the result contract; no run is taken as held or lost.
#[test]
fn answers_that_are_not_the_distinct_runs_are_a_decode_error() {
    let first = run(Uuid::new_v4(), generation());
    let second = run(Uuid::new_v4(), generation());
    let held = RunClaimState::Held(HeldPhase::Running);
    for (case, answers, position) in [
        ("a missing answer", vec![answer(first, held)], 1),
        (
            "answers out of order",
            vec![answer(second, held), answer(first, held)],
            0,
        ),
        (
            "an extra answer",
            vec![
                answer(first, held),
                answer(second, held),
                answer(run(Uuid::new_v4(), generation()), held),
            ],
            2,
        ),
    ] {
        match answers_for_runs(&[first, second], answers) {
            Err(RowDecodeError::Shape { statement, reason }) => {
                assert_eq!(statement, "run_claim_states", "{case}");
                assert!(
                    reason.ends_with(&format!("first difference at position {position}")),
                    "{case}: {reason}"
                );
            }
            other => panic!("{case}: {other:?}"),
        }
    }
}

/// No run sends nothing and answers nothing; more runs than the bound are
/// refused before the checkout.
#[tokio::test]
async fn no_run_and_too_many_runs_send_nothing() {
    let pool = core_pool_for_test_url(UNUSED_URL);
    let over: Vec<RunClaim> = (0..=MAX_RUN_CLAIM_STATES_READ)
        .map(|_| run(Uuid::new_v4(), generation()))
        .collect();

    let none = read_run_claim_states(&pool, StatementLog::Off, WORKER_ID, &[])
        .await
        .expect("no run reads nothing");
    let refused = read_run_claim_states(&pool, StatementLog::Off, WORKER_ID, &over).await;

    assert_eq!(none, Vec::new());
    match refused {
        Err(RunClaimStatesReadError::TooManyRuns { count }) => {
            assert_eq!(count, MAX_RUN_CLAIM_STATES_READ + 1);
        }
        other => panic!("{other:?}"),
    }
}

/// One RUNNING task of [`WORKER_ID`] at [`generation`], with the finalizing
/// marker when `finalizing`; returns its run.
async fn seed_running(pool: &TestPool, finalizing: bool) -> RunClaim {
    let task_id = Uuid::new_v4();
    sql::query(
        "INSERT INTO horsies_tasks (
            id, task_name, queue_name, priority, input, task_options, execution,
            retention_class_key, sent_at, created_at, command_fingerprint_version,
            command_fingerprint, idempotency_key_digest, status, enqueued_at,
            claimed_at, claimed_by_worker_id, claim_expires_at, started_at,
            finalizing_at, finalizing_by_worker_id, worker_pid, worker_hostname,
            worker_process_name, retry_count, max_retries, next_retry_at, good_until,
            is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id,
            rerun_root_task_id
        ) VALUES (
            $1, 'run_claim_states_spec', 'default', 100, '{}', NULL, 'ISOLATED',
            'forever', NOW(), NOW(), 1,
            decode(repeat('00', 32), 'hex'), NULL, 'RUNNING', NOW(),
            $2, $3, NULL, NOW(),
            CASE WHEN $4 THEN NOW() END, CASE WHEN $4 THEN $3 END, 4242, 'claim-host',
            'claim-process', 0, 0, NULL, NULL,
            FALSE, NOW(), FALSE, NULL,
            NULL
        )",
    )
    .bind(task_id)
    .bind(generation())
    .bind(WORKER_ID)
    .bind(finalizing)
    .execute(pool)
    .await
    .expect("seed a running task");
    run(task_id, generation())
}

/// The read on a database: a running run, a finalizing run (held, not
/// lost), the same task at another claim generation and a task in neither
/// table, each once, in input order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_read_gives_each_run_its_claim_state() {
    let pool = crate::test_support::migrated_pool().await;
    let running = seed_running(&pool, false).await;
    let finalizing = seed_running(&pool, true).await;
    let other_generation = run(
        running.task_id,
        running.claimed_at - chrono::Duration::seconds(1),
    );
    let missing = run(Uuid::new_v4(), generation());
    let core = core_pool_for_test_url(pool.url());

    let states = read_run_claim_states(
        &core,
        StatementLog::Off,
        WORKER_ID,
        &[running, finalizing, other_generation, running, missing],
    )
    .await
    .expect("the read runs");

    assert_eq!(
        states,
        vec![
            answer(running, RunClaimState::Held(HeldPhase::Running)),
            answer(finalizing, RunClaimState::Held(HeldPhase::Finalizing)),
            answer(
                other_generation,
                RunClaimState::ClaimLost(LostEvidence::LiveAtOtherClaim)
            ),
            answer(missing, RunClaimState::ClaimLost(LostEvidence::NotFound)),
        ]
    );
}

/// An empty worker id is refused before the checkout, with runs and with
/// none: nothing is sent, and it is no answer that every run is lost.
#[tokio::test]
async fn an_empty_worker_id_is_refused_and_nothing_is_sent() {
    let pool = core_pool_for_test_url(UNUSED_URL);
    let held = run(Uuid::new_v4(), generation());

    let with_runs = read_run_claim_states(&pool, StatementLog::Off, "", &[held]).await;
    let without_runs = read_run_claim_states(&pool, StatementLog::Off, "", &[]).await;

    assert!(matches!(
        with_runs,
        Err(RunClaimStatesReadError::EmptyWorkerId)
    ));
    assert!(matches!(
        without_runs,
        Err(RunClaimStatesReadError::EmptyWorkerId)
    ));
}

/// A claim generation with nanoseconds reads as its microsecond value: the
/// column cannot hold more, and the answer is the run, not a shape error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_generation_with_nanoseconds_is_read_at_microseconds() {
    let pool = crate::test_support::migrated_pool().await;
    let running = seed_running(&pool, false).await;
    let with_nanoseconds = run(
        running.task_id,
        running.claimed_at + chrono::Duration::nanoseconds(789),
    );
    let core = core_pool_for_test_url(pool.url());

    let states = read_run_claim_states(&core, StatementLog::Off, WORKER_ID, &[with_nanoseconds])
        .await
        .expect("the read runs");

    assert_eq!(
        states,
        vec![answer(running, RunClaimState::Held(HeldPhase::Running))]
    );
}

/// The cut is pure: nanoseconds go, microseconds stay.
#[test]
fn the_cut_keeps_microseconds_and_drops_nanoseconds() {
    let input = run(
        Uuid::new_v4(),
        generation() + chrono::Duration::nanoseconds(999),
    );

    let cut = runs_at_column_precision(&[input]);

    assert_eq!(cut, vec![run(input.task_id, generation())]);
}
